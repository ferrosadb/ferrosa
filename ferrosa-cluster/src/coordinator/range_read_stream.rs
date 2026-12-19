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

//! ADR-020 streaming variant of `coordinate_range_read_limited_rows`.
//!
//! Replaces the legacy single-shot `RangeReadRequest` per-replica
//! RPC with a multi-message streaming RPC keyed by `request_id`.
//! Local reads stay direct (no internode hop); each remote replica
//! receives a `RangeReadStreamRequest` and streams chunks back via
//! `Lane::Bulk` until a `RangeReadStreamDone` terminator. The
//! coordinator's `StreamRouter` dispatches the inbound chunks to
//! the per-request `mpsc::Receiver`; `consume_range_stream`
//! assembles them under an `IdleTimeoutWatchdog`.
//!
//! Wall-clock is unbounded — PB-scale scans take as long as they
//! take. Only genuine stalls (peer crashed mid-stream, network
//! partition with no further chunks or heartbeats) abort the
//! consume.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use ferrosa_net::codec::Lane;
use ferrosa_net::idle_timeout::IdleTimeoutWatchdog;
use ferrosa_net::message::Message;
use ferrosa_net::task_pool::TaskPool;
use ferrosa_sstable::types::Partition;
use ferrosa_storage::TableId;
use futures::{Stream, StreamExt};
use tokio::sync::mpsc;

use super::stream_consumer::StreamConsumeError;
use super::ClusterCoordinator;
use crate::error::ClusterError;
use crate::raft::handlers::{
    partition_from_wire, RangeReadStreamCancelPayload, RangeReadStreamChunkPayload,
    RangeReadStreamDonePayload, RangeReadStreamHeartbeatPayload, RangeReadStreamRequestPayload,
    StreamResumePositionWire,
};
use crate::ring::strategy::ReplicationStrategy;
use crate::write_path::ScanResume;

/// Idle deadline on the streaming receiver. Reset on every chunk OR
/// heartbeat. A producer that stops sending entirely for longer
/// than this aborts the consume. Tunable later via NetConfig.
///
/// The Phase 1 handler emits a heartbeat every 3 s while a slow
/// storage read blocks (see stream_request_handler::HEARTBEAT_INTERVAL).
/// 30 s leaves room for runtime starvation under heavy concurrent
/// compaction load — if the handler can't even get scheduled for
/// 30 s the peer is genuinely stuck and aborting is correct.
const STREAMING_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Default longest a remote stream may go without a DATA frame (chunk or Done)
/// before the coordinator fails it, however many heartbeats arrive meanwhile.
///
/// Heartbeats reset the idle watchdog, and a replica built before heartbeats
/// were progress-gated sends one every 3 s even while its walk is stuck. That
/// kept a remote stream "alive" forever, and the index merge above it held the
/// coordinator's own local walker parked inside `tables.read()`. This deadline
/// is the backstop heartbeats cannot reset.
///
/// Budget: 10x the idle timeout (5 min). A current replica heartbeats only on
/// progress, so its stuck walk is caught by the 30 s idle timeout; this bound
/// only has to catch the old ones, and it must not fail a legitimately slow
/// walk. The slowest legitimate gap is a walk rehydrating evicted SSTables
/// before its next hit: one 16 MiB ranged part per request at the default
/// `FERROSA_S3_MAX_REQUESTS_PER_SECOND=20` throttle is about 320 MiB/s, so 5
/// minutes covers a gap of tens of GiB of downloads between two rows.
/// Override with `FERROSA_STREAM_NO_DATA_DEADLINE_SECS` (read once).
const DEFAULT_STREAM_NO_DATA_DEADLINE: Duration =
    Duration::from_secs(STREAMING_IDLE_TIMEOUT.as_secs() * 10);

/// The no-data deadline in force: [`DEFAULT_STREAM_NO_DATA_DEADLINE`] unless
/// `FERROSA_STREAM_NO_DATA_DEADLINE_SECS` names a positive number of seconds.
/// An unparsable or zero value is refused loudly at first use and the default
/// applies.
fn stream_no_data_deadline() -> Duration {
    static DEADLINE: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *DEADLINE.get_or_init(
        || match std::env::var("FERROSA_STREAM_NO_DATA_DEADLINE_SECS") {
            Err(_) => DEFAULT_STREAM_NO_DATA_DEADLINE,
            Ok(raw) => match raw.trim().parse::<u64>() {
                Ok(secs) if secs > 0 => Duration::from_secs(secs),
                _ => {
                    tracing::error!(
                        value = raw,
                        default_secs = DEFAULT_STREAM_NO_DATA_DEADLINE.as_secs(),
                        "FERROSA_STREAM_NO_DATA_DEADLINE_SECS must be a positive integer; \
                     using the default"
                    );
                    DEFAULT_STREAM_NO_DATA_DEADLINE
                }
            },
        },
    )
}

/// Default idle budget for one merge source to produce its next fragment.
///
/// The N-way merge picks the next token by walking its cursors **in order** and
/// awaiting each one (`run_fragment_merge_nway_inner`), so a source that never
/// yields wedges every source behind it -- the merge never even polls them.
///
/// Remote sources are already guarded: `spawn_replica_fragment_stream` wraps
/// each one in `clean_end_guarded_stream`, whose 30 s `IdleTimeoutWatchdog`
/// turns a quiet peer into a loud, retryable `IdleTimeout`. The LOCAL engine
/// stream has no such guard -- it enters the merge directly from
/// `storage.range_iter_fragmented`, unwrapped. One slow local read therefore
/// parked the entire scan, including its already-ready remote sources, until the
/// CONSUMER's own timeout fired: the live `paged: a pull stalled for 30s`.
///
/// This gives the local source the same budget its remote siblings already
/// have, so a wedge becomes a loud error that NAMES the condition instead of an
/// unbounded wait. The bound applies to EVERY fragment pull, not just the first:
/// `FragmentCursor` re-arms `primed` after each consumed fragment, so a source
/// that goes quiet mid-scan is bounded too. The default matches the remote
/// watchdog so every source has one uniform budget.
///
/// Overridable so tests can exercise the timeout without waiting it out; the
/// value is a process-wide tunable read once, not per pull.
const DEFAULT_MERGE_SOURCE_FRAGMENT_TIMEOUT: Duration = STREAMING_IDLE_TIMEOUT;

/// Idle budget for one merge source to produce its next fragment.
///
/// See [`DEFAULT_MERGE_SOURCE_FRAGMENT_TIMEOUT`]. A test build may shorten it
/// through [`set_merge_source_fragment_timeout_for_test`]; production always
/// reads the default, so the override does not exist there at all.
#[cfg(test)]
pub(crate) fn merge_source_fragment_timeout() -> Duration {
    match MERGE_SOURCE_FRAGMENT_TIMEOUT_OVERRIDE.load(std::sync::atomic::Ordering::Relaxed) {
        0 => DEFAULT_MERGE_SOURCE_FRAGMENT_TIMEOUT,
        ms => Duration::from_millis(ms),
    }
}

#[cfg(not(test))]
pub(crate) fn merge_source_fragment_timeout() -> Duration {
    DEFAULT_MERGE_SOURCE_FRAGMENT_TIMEOUT
}

#[cfg(test)]
static MERGE_SOURCE_FRAGMENT_TIMEOUT_OVERRIDE: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Install a shorter merge-source fragment budget for a test.
///
/// Test-only: production must keep the default that matches the remote idle
/// watchdog. Proving this timeout with the real default would cost the full
/// budget per test, which is why the override exists.
#[cfg(test)]
pub(crate) fn set_merge_source_fragment_timeout_for_test(timeout: Duration) {
    MERGE_SOURCE_FRAGMENT_TIMEOUT_OVERRIDE.store(
        timeout.as_millis() as u64,
        std::sync::atomic::Ordering::Relaxed,
    );
}

/// Pull one fragment from a merge source, bounded by
/// [`merge_source_fragment_timeout`].
///
/// THE reason this exists: every merge in this file awaits sources in order, so
/// a source that never yields wedges every source behind it, and the merge can
/// only surface the problem by waiting. Remote sources are independently guarded
/// (`clean_end_guarded_stream`'s `IdleTimeoutWatchdog`), but a LOCAL engine
/// stream is handed to the merge unwrapped, so nothing else bounds it. Bounding
/// the pull here is what turns "wedged forever, observed as the caller's own
/// timeout" into a loud, retryable error that names the condition.
///
/// `context` identifies the merge in the error so a live failure is legible.
pub(crate) async fn next_fragment_bounded<S>(
    stream: &mut S,
    context: &str,
) -> Option<Result<Partition, ClusterError>>
where
    S: futures::Stream<Item = Result<Partition, ClusterError>> + Unpin,
{
    next_fragment_bounded_with_admission(stream, context, None).await
}

/// [`next_fragment_bounded`], for a LOCAL engine stream whose producer records
/// its admissions (t_4b7d9c72).
///
/// The budget wraps `stream.next()`, and for a local stream that future includes
/// the scheduler's whole admission queue: the producer only starts producing
/// once admitted. On a loaded runner a scan legitimately queued behind a slower
/// scan therefore burns the same budget as a scan whose walk is wedged. Reporting
/// the first as "the source produced no fragment" is a false accusation about the
/// source, and it is the CI flake this names — #499 and #500 red at exactly
/// 30.24 s and 30.60 s on a test file byte-identical to main.
///
/// When the producer's own record says it spent most of the budget queued rather
/// than holding a slot, the error says so and stays RETRYABLE: nothing about the
/// source is wrong, the node was busy. A producer that did hold its slot and
/// produced nothing is genuinely wedged, and keeps the fail-loud unproductive
/// report. Neither case is silenced; the difference is which condition is named.
pub(crate) async fn next_fragment_bounded_with_admission<S>(
    stream: &mut S,
    context: &str,
    admission: Option<&ferrosa_storage::store::ScanAdmission>,
) -> Option<Result<Partition, ClusterError>>
where
    S: futures::Stream<Item = Result<Partition, ClusterError>> + Unpin,
{
    let budget = merge_source_fragment_timeout();
    match tokio::time::timeout(budget, stream.next()).await {
        // A timeout becomes an ERROR ITEM, the same shape as an upstream error,
        // so every caller's existing error arm reports it -- no caller can
        // accidentally treat the wedge as a clean end-of-stream.
        Err(_elapsed) => {
            if let Some(admission) = admission {
                if admission.starved_rather_than_wedged(budget) {
                    return Some(Err(ClusterError::from(
                        crate::error::ClusterErrorKind::Overloaded(format!(
                            "streaming range read: a {context} source was still queued for \
                             scan admission after {}ms (it has held a slot for {}us across {} \
                             run(s), so this is scheduler starvation under load, not a stuck \
                             walk); retry, the source itself is healthy",
                            budget.as_millis(),
                            admission.slot_micros(),
                            admission.admitted_runs()
                        )),
                    )));
                }
            }
            Some(Err(ClusterError::Internal(format!(
                "streaming range read: a {context} source produced no fragment within {}ms; \
                 failing loudly rather than waiting forever (one silent source must not stall \
                 the scan)",
                budget.as_millis()
            ))))
        }
        Ok(item) => item,
    }
}

/// Per-request buffer for the StreamRouter receiver. Bounded so a
/// slow consumer back-pressures the inbound dispatch (chunks queue
/// up at the lane until the consumer drains).
pub(crate) const STREAM_RECEIVER_BUFFER: usize = 32;

/// Default per-chunk partition count emitted by the streaming
/// range-read handler. Picked so each chunk message fits comfortably
/// inside the Bulk lane MTU envelope even for wide partitions, while
/// still amortizing the per-message frame overhead. Tunable later
/// via NetConfig.
pub const STREAMING_CHUNK_PARTITIONS: usize = 64;

/// Producer flow-control window: chunk frames per stream request
/// (t_a0f922a3 mode 2). The remote producer fires chunks with no per-frame
/// acknowledgement, so everything it emits beyond what the consumer has
/// drained sits in the coordinator's bounded route buffer
/// ([`STREAM_RECEIVER_BUFFER`]). Without a window, any scan larger than the
/// buffer overflows it the moment the consumer is slower than the wire —
/// `StreamRouter::route` then FAIL-LOUD-closes the route and the query dies
/// with a retryable ReadTimeout that drivers retry forever (the live
/// `SELECT id FROM vfix.nums` paged scan blocked >14 min).
///
/// The producer stops after this many chunks and reports a resume position
/// in its Done; the coordinator's per-replica forwarder fires a continuation
/// request only after the consumer has drained the window. Un-drained frames
/// per stream are therefore ≤ `STREAM_WINDOW_CHUNKS` + 1 (Done) + a few
/// heartbeats (which are lossy on a full buffer), comfortably under
/// [`STREAM_RECEIVER_BUFFER`].
pub(crate) const STREAM_WINDOW_CHUNKS: u32 = 16;

const _: () = assert!(
    (STREAM_WINDOW_CHUNKS as usize) + 1 < STREAM_RECEIVER_BUFFER,
    "a full producer window plus its Done must fit in the route buffer"
);

/// Diagnostic counters for the windowed multi-replica forwarder. A steady-state
/// non-zero `forwarder_error_send_dropped` or `forwarder_abandoned_with_resume`
/// on a healthy full-drain scan is the signature of the silent-partial bug
/// (t_a0f922a3 bug #2): a source dropped out mid-scan and its failure was not
/// delivered to the consumer, so the scan looked complete while rows remained.
///
/// Always compiled (not test-gated) so a live deploy can assert on them via the
/// same counters an integration harness reads.
pub mod forwarder_diag {
    use std::sync::atomic::{AtomicU64, Ordering};

    pub(super) static ERROR_SEND_DROPPED: AtomicU64 = AtomicU64::new(0);
    pub(super) static CONTINUATIONS_FIRED: AtomicU64 = AtomicU64::new(0);

    /// Count of times a per-replica forwarder produced a loud error
    /// (idle timeout / closed-before-Done / decode) but could NOT deliver it to
    /// the consumer because the merged output was already gone. Each such event
    /// is a place a scan could silently look complete while a replica had more
    /// data — it MUST stay 0 on a full-drain scan.
    pub fn error_send_dropped() -> u64 {
        ERROR_SEND_DROPPED.load(Ordering::Relaxed)
    }

    /// Count of window continuations fired across all replica forwarders. Used
    /// by tests to prove the many-window regime is actually exercised.
    pub fn continuations_fired() -> u64 {
        CONTINUATIONS_FIRED.load(Ordering::Relaxed)
    }

    /// Reset both counters. Test-only entry point (a live deploy reads
    /// monotonic counters); kept un-gated so integration tests in a separate
    /// crate can call it.
    pub fn reset() {
        ERROR_SEND_DROPPED.store(0, Ordering::Relaxed);
        CONTINUATIONS_FIRED.store(0, Ordering::Relaxed);
    }
}

pub type ClusterPartitionStream =
    Pin<Box<dyn Stream<Item = crate::error::Result<Partition>> + Send>>;

/// Type-erased fragment stream, so heterogeneous sources (the local engine
/// stream and N remote replica receivers) can share one
/// `FragmentCursor<BoxedFragmentStream>` type inside the N-way merge.
type BoxedFragmentStream = Pin<Box<dyn Stream<Item = Result<Partition, ClusterError>> + Send>>;

impl ClusterCoordinator {
    /// COUNT(*) over the whole token ring for `table_id`, at the NODE's
    /// default consistency level.
    ///
    /// Use `coordinate_range_count_with` when the caller carries a
    /// client-requested CL — passing the node default in that case silently
    /// answers at the wrong consistency.
    ///
    /// Fast path: when the local node provably owns every token range at the
    /// configured consistency (`range_read_remotes` needs none — e.g. CL=ONE with
    /// the keyspace RF spanning the cluster), count locally via
    /// `StorageEngine::count_range`, which uses the metadata-only merger
    /// (`range_merger::merger_for_metadata_sources`) so cell payloads are
    /// byte-skipped at every SSTable.
    ///
    /// Fan-out path: otherwise the local replica holds only the partitions in
    /// its owned token ranges, so a local-only count would UNDERCOUNT. The
    /// count then drives the same CL-selected, token-deduped streaming
    /// range-read fan-out the full `SELECT` uses and sums the live rows.
    pub async fn coordinate_range_count(&self, table_id: &TableId) -> crate::error::Result<u64> {
        // Legacy no-strategy entry point. The production CQL COUNT path threads
        // the table's real `ReplicationStrategy` through
        // `coordinate_range_count_with`; this shim exists for callers with no
        // keyspace in hand and falls back to the coordinator's formation
        // default. Do NOT route a real table count here — keying the fan-out
        // decision on a cluster-wide default is exactly the t_8c4e44e8 residue.
        let fallback = crate::ring::strategy::ReplicationStrategy::Simple {
            replication_factor: self.default_rf,
        };
        self.coordinate_range_count_with(table_id, self.default_cl, &fallback)
            .await
    }

    /// COUNT(*) over the whole token ring at an EXPLICIT consistency level.
    ///
    /// Callers that carry a client-requested CL must use this. The
    /// no-CL `coordinate_range_count` exists only for callers that
    /// genuinely mean "the node default", and delegates here.
    ///
    /// Without this the ADR-020 COUNT(*) fast path had nowhere to put the
    /// request's CL, so it substituted `self.default_cl` — while the full
    /// `SELECT` path on the same table threads `ctx.consistency` through.
    /// The two disagreed silently, and the disagreement UNDER-reports: with
    /// RF == node_count and a locally-satisfiable default, `remotes` is
    /// empty and the count is served from local storage alone, so a client
    /// that asked for QUORUM or ALL got a local-only tally with no error.
    pub async fn coordinate_range_count_with(
        &self,
        table_id: &TableId,
        cl: crate::consistency::ConsistencyLevel,
        strategy: &crate::ring::strategy::ReplicationStrategy,
    ) -> crate::error::Result<u64> {
        self.coordinate_range_count_matching(table_id, cl, strategy, &|_| true)
            .await
    }

    /// `coordinate_range_count_with`, counting only partitions whose key
    /// satisfies `matches`.
    ///
    /// The predicate is applied at the COORDINATOR in both branches — the
    /// local metadata count and the fanned-out merge — because both have the
    /// partition key in hand. Nothing new goes on the wire, so a mixed-version
    /// cluster needs no upgrade ordering for this.
    ///
    /// What it is for: any WHERE clause used to disqualify the ADR-020 fast
    /// path entirely, sending `COUNT(*) WHERE <pk component> = ?` through a
    /// secondary-index walk — 24s against the unfiltered count's 0.32s over
    /// the same 103,664 rows on a live cluster.
    pub async fn coordinate_range_count_matching(
        &self,
        table_id: &TableId,
        cl: crate::consistency::ConsistencyLevel,
        strategy: &crate::ring::strategy::ReplicationStrategy,
        matches: &(dyn Fn(&ferrosa_common::key::DecoratedKey) -> bool + Sync),
    ) -> crate::error::Result<u64> {
        self.coordinate_count_matching_impl(table_id, cl, strategy, matches, false)
            .await
    }

    /// Visibility-correct single-row count over the same selected replicas as a scan.
    pub async fn coordinate_live_single_row_count_matching(
        &self,
        table_id: &TableId,
        cl: crate::consistency::ConsistencyLevel,
        strategy: &crate::ring::strategy::ReplicationStrategy,
        matches: &(dyn Fn(&ferrosa_common::key::DecoratedKey) -> bool + Sync),
    ) -> crate::error::Result<u64> {
        self.coordinate_count_matching_impl(table_id, cl, strategy, matches, true)
            .await
    }

    async fn coordinate_count_matching_impl(
        &self,
        table_id: &TableId,
        cl: crate::consistency::ConsistencyLevel,
        strategy: &crate::ring::strategy::ReplicationStrategy,
        matches: &(dyn Fn(&ferrosa_common::key::DecoratedKey) -> bool + Sync),
        live_single_row: bool,
    ) -> crate::error::Result<u64> {
        // Correctness over speed (forge t_8c4e44e8): the local replica only
        // holds the partitions whose tokens fall in ITS owned ranges. When the
        // TABLE's keyspace RF does not span the whole ring (`RF < node_count`,
        // or any CL that demands more than the local response), the local-only
        // metadata count silently returns a nondeterministic UNDERCOUNT — it
        // tallies only the locally-resident subset while a full `SELECT`
        // (which fans out + dedups by token) sees every row.
        //
        // The fan-out decision MUST be keyed on THIS TABLE's replication
        // strategy, never the coordinator's `default_rf`. `default_rf` is the
        // MAX RF across every user keyspace, frozen at cluster formation
        // (`resolve_formation_rf`), so any cluster that contains a keyspace with
        // `RF == node_count` sets it to `node_count` and the gate would then
        // conclude "local owns everything" for a lower-RF table too — counting
        // just the local share. (That was the residue of the 2026-06 fix: it
        // keyed on `default_rf`, so it held only when `RF >= node_count`.)
        //
        // When `range_read_remotes` needs none the local node provably owns every
        // token range at this CL, so the fast metadata path is exact. Otherwise
        // we MUST fan out across replicas and count the token-deduped result —
        // never the local subset.
        if self.range_read_remotes(cl, strategy).needed == 0 {
            return if live_single_row {
                self.storage
                    .count_live_single_row_range_matching(table_id, None, None, matches)
            } else {
                self.storage
                    .count_range_matching(table_id, None, None, matches)
            }
            .map_err(ClusterError::Storage);
        }

        // Fan out the unbounded streaming range read (local + CL-selected
        // remotes, token-aware N-way merge, deduped by token) and count the
        // live rows. Fragments of one partition share a key, so summing
        // `rows.len()` across fragments yields that partition's row count; the
        // static row only rides the first fragment. This matches
        // `StorageEngine::count_range`'s COUNT(*) semantics (one per row, plus
        // one for a present static row) but over the WHOLE ring.
        let mut stream = self
            .coordinate_range_read_stream_all_with(table_id, 0, cl, strategy)
            .await?;
        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0)
            .min(i32::MAX as u64) as i32;
        let mut total: u64 = 0;
        while let Some(item) = stream.next().await {
            let partition = item?;
            if !matches(&partition.key) {
                continue;
            }
            if live_single_row
                && (partition.static_row.is_some()
                    || partition.rows.iter().any(|r| !r.clustering.is_empty()))
            {
                return Err(ClusterError::Storage(ferrosa_common::Error::InvalidFormat(
                    "single-row count received clustered/static rows".into(),
                )));
            }
            let rows = if live_single_row {
                partition
                    .rows
                    .iter()
                    .filter(|r| r.is_visible_at(now_secs))
                    .count()
            } else {
                partition.rows.len()
            };
            total = total.saturating_add(rows as u64);
            if partition.static_row.is_some() {
                total = total.saturating_add(1);
            }
        }
        Ok(total)
    }
}

/// Number of REMOTE replicas to query for a range read at the given
/// consistency level. Local replica always reads directly (counts as
/// one satisfied response), so this returns the *additional* remote
/// count needed.
///
/// For RF == node_count (every node owns every token range, typical
/// in the dev/test cluster), CL=ONE / LOCAL_ONE is satisfied by the
/// local read alone and we return 0 — full fan-out is wasted work
/// since dedup would just collapse identical replica copies anyway.
///
/// For RF < node_count we cannot prove the local node owns every
/// partition without a token-range-aware query plan; conservatively
/// fall back to the existing all-remotes fan-out until that proper
/// path lands. (Filed as next-step in
/// bug-streaming-range-read-perf-50x-floor.md.)
fn remote_count_for_cl(
    cl: crate::consistency::ConsistencyLevel,
    rf: usize,
    node_count: usize,
    remote_count: usize,
) -> usize {
    use crate::consistency::ConsistencyLevel as CL;
    if rf == 0 || matches!(cl, CL::EachQuorum | CL::Serial | CL::LocalSerial) {
        return remote_count + 1;
    }
    // RF<cluster — fall back to full fan-out for correctness.
    if rf < node_count {
        return remote_count;
    }
    // RF==cluster — local has every partition. Apply CL.
    match cl {
        CL::One | CL::LocalOne => 0,
        // QUORUM/ALL: contact enough remotes to satisfy CL beyond
        // the local response. For RF=N, QUORUM = floor(N/2)+1.
        CL::Quorum | CL::LocalQuorum => {
            let needed = rf / 2 + 1; // QUORUM count including local
            needed.saturating_sub(1)
        }
        CL::All => rf.saturating_sub(1),
        CL::Two => 1,
        CL::Three => 2,
        // Unsupported read scopes cannot establish a certificate.
        _ => remote_count + 1,
    }
}

fn apply_row_limit(mut partition: Partition, row_limit: usize) -> Partition {
    if row_limit > 0 {
        partition.rows.truncate(row_limit);
    }
    partition
}

/// Apply a per-partition row cap to a MERGED fragment stream (the output of
/// `run_fragment_merge_nway`), forwarding capped fragments to `out_tx`.
///
/// A partition arrives as a contiguous run of fragments sharing one `key` (the
/// header — partition deletion + static row — rides on the first fragment).
/// We count emitted clustering rows per key and truncate at `row_limit`,
/// dropping the fully-capped tail fragments. The result is byte-identical to
/// running [`apply_row_limit`] on the whole merged partition — but streaming,
/// so memory stays `O(num_sources + k)`. `row_limit == 0` means "no cap" and
/// forwards everything unchanged.
///
/// Used for capped (`LIMIT N` + partition-key equality) multi-replica range
/// scans, which target bounded partitions; this replaces the former loud
/// refusal of that shape.
async fn apply_per_partition_row_limit(
    mut in_rx: mpsc::Receiver<crate::error::Result<Partition>>,
    row_limit: usize,
    out_tx: mpsc::Sender<crate::error::Result<Partition>>,
) {
    let mut cur_key: Option<ferrosa_common::DecoratedKey> = None;
    let mut emitted: usize = 0;
    while let Some(item) = in_rx.recv().await {
        let mut p = match item {
            Ok(p) => p,
            Err(e) => {
                let _ = out_tx.send(Err(e)).await;
                return;
            }
        };
        if row_limit == 0 {
            if out_tx.send(Ok(p)).await.is_err() {
                return;
            }
            continue;
        }
        if cur_key.as_ref() != Some(&p.key) {
            cur_key = Some(p.key.clone());
            emitted = 0;
        }
        let remaining = row_limit.saturating_sub(emitted);
        if p.rows.len() > remaining {
            p.rows.truncate(remaining);
        }
        emitted += p.rows.len();
        // Forward when the fragment still carries rows, or it is the
        // header-bearing first fragment of a partition (partition deletion or a
        // static row must survive a row cap). Otherwise it is a fully-capped
        // tail fragment — drop it.
        let carries_header =
            p.static_row.is_some() || p.deletion != ferrosa_sstable::types::DeletionTime::LIVE;
        if (!p.rows.is_empty() || carries_header) && out_tx.send(Ok(p)).await.is_err() {
            return;
        }
    }
}

/// Map a streaming-fragment failure to the error surfaced to the client.
///
/// t_4b94ab56: a remote replica's fragment stream closing or going idle before
/// its terminating `Done` is a TRANSIENT, RETRYABLE condition (a replica dropped
/// mid-stream), not an internal bug. Range scans are idempotent, so we surface
/// these as `ReadTimeout` — which standard drivers (and ferrosa-memory) retry —
/// instead of an opaque `internal: ChannelClosedBeforeDone`. Genuine protocol
/// faults (decode / unexpected frame) stay `Internal` so they remain loud for
/// diagnosis.
fn next_remote_error(err: StreamConsumeError) -> crate::error::Result<Partition> {
    let cluster_err = match err {
        StreamConsumeError::ChannelClosedBeforeDone {
            delivered_done,
            expected_done,
        } => {
            tracing::warn!(
                delivered_done,
                expected_done,
                "streaming range read: remote stream closed before Done — returning retryable ReadTimeout"
            );
            ClusterError::from(crate::error::ClusterErrorKind::ReadTimeout {
                // Per-replica fragment granularity; representative — the exact
                // fan-out CL is not threaded to this depth.
                consistency: "ONE".to_string(),
                received: delivered_done,
                required: expected_done,
                // The scan was incomplete, so no usable data — signal retry.
                data_present: false,
            })
        }
        StreamConsumeError::IdleTimeout {
            request_id,
            idle_timeout,
        } => {
            tracing::warn!(
                request_id,
                ?idle_timeout,
                "streaming range read: idle timeout — returning retryable ReadTimeout"
            );
            ClusterError::from(crate::error::ClusterErrorKind::ReadTimeout {
                consistency: "ONE".to_string(),
                received: 0,
                required: 1,
                data_present: false,
            })
        }
        StreamConsumeError::NoData {
            request_id,
            no_data_deadline,
        } => {
            tracing::warn!(
                request_id,
                ?no_data_deadline,
                "streaming range read: replica sent heartbeats but no data within the no-data \
                 deadline — returning retryable ReadTimeout"
            );
            ClusterError::from(crate::error::ClusterErrorKind::ReadTimeout {
                consistency: "ONE".to_string(),
                received: 0,
                required: 1,
                data_present: false,
            })
        }
        // Decode / unexpected-frame faults are genuine protocol bugs — keep them
        // loud (non-retryable) so they surface for diagnosis.
        other => ClusterError::Internal(format!("streaming range read: {other:?}")),
    };
    Err(cluster_err)
}

/// How a per-replica forwarder task ended. `Abandoned`/`Failed` mean the
/// REMOTE producer may still be streaming — the coordinator must fire a
/// `RangeReadStreamCancel` so the replica stops between batches instead
/// of scanning the whole table into `Lane::Bulk` for nobody (t_3fc6be3c: the
/// uncancelled `pages × replicas` producers starved live streams into
/// heartbeat-defunct connections and OOM-killed replicas).
#[derive(Debug, Clone, PartialEq, Eq)]
enum ForwardOutcome {
    /// The stream terminated normally (every expected `Done` delivered).
    /// `resume` is `Some` when the producer stopped at its flow-control
    /// window with more data remaining — the caller continues the logical
    /// stream by firing a fresh request from that position.
    Completed {
        resume: Option<StreamResumePositionWire>,
    },
    /// The consumer dropped the merged stream mid-flight (a paged read fills
    /// its page and abandons the rest — every page but the last does this).
    Abandoned,
    /// The stream failed (idle timeout, route closed, decode error); the
    /// error was forwarded to the consumer as a loud, retryable failure.
    Failed,
}

async fn forward_remote_range_stream(
    receiver: mpsc::Receiver<Message>,
    request_id: u32,
    expected_done: usize,
    tx: mpsc::Sender<crate::error::Result<Partition>>,
) -> ForwardOutcome {
    match forward_remote_range_stream_inner(receiver, request_id, expected_done, tx.clone()).await {
        Ok(outcome) => outcome,
        Err(err) => {
            if tx.send(next_remote_error(err)).await.is_err() {
                // The consumer already dropped the merged output, so this loud
                // error was discarded. If the consumer abandoned deliberately
                // (paged read filled its page) this is benign; on a full drain
                // it means a replica's failure vanished — the silent-partial
                // signature. Counted so tests + live metrics can catch it.
                forwarder_diag::ERROR_SEND_DROPPED
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            ForwardOutcome::Failed
        }
    }
}

async fn forward_remote_range_stream_inner(
    receiver: mpsc::Receiver<Message>,
    request_id: u32,
    expected_done: usize,
    tx: mpsc::Sender<crate::error::Result<Partition>>,
) -> Result<ForwardOutcome, StreamConsumeError> {
    let mut watchdog = IdleTimeoutWatchdog::new(receiver, STREAMING_IDLE_TIMEOUT);
    let mut delivered_done = 0usize;
    let mut resume: Option<StreamResumePositionWire> = None;
    // Heartbeats reset the watchdog but not this: see
    // [`DEFAULT_STREAM_NO_DATA_DEADLINE`].
    let no_data_deadline = stream_no_data_deadline();
    let mut data_deadline = tokio::time::Instant::now() + no_data_deadline;

    loop {
        if delivered_done >= expected_done {
            return Ok(ForwardOutcome::Completed { resume });
        }

        // Notice consumer abandonment PROMPTLY — even when the producer is
        // between chunks and nothing is arriving — so the caller can cancel
        // the remote producer instead of waiting for the next frame (or the
        // 30 s idle timeout) to observe the closed channel.
        let next = tokio::select! {
            biased;
            _ = tx.closed() => return Ok(ForwardOutcome::Abandoned),
            _ = tokio::time::sleep_until(data_deadline) => {
                return Err(StreamConsumeError::NoData {
                    request_id,
                    no_data_deadline,
                });
            }
            next = watchdog.next() => next,
        };
        let next = next.map_err(|elapsed| StreamConsumeError::IdleTimeout {
            request_id,
            idle_timeout: elapsed.idle_timeout,
        })?;

        let frame = match next {
            Some(msg) => msg,
            None => {
                return Err(StreamConsumeError::ChannelClosedBeforeDone {
                    delivered_done,
                    expected_done,
                });
            }
        };

        match frame {
            Message::RangeReadStreamChunk(bytes) => {
                let chunk =
                    bincode::deserialize::<RangeReadStreamChunkPayload>(&bytes).map_err(|e| {
                        StreamConsumeError::Decode(Box::new(
                            crate::coordinator::stream_consumer::StreamDecodeFailure {
                                request_id,
                                which: "RangeReadStreamChunk",
                                message: e.to_string(),
                            },
                        ))
                    })?;
                for partition in chunk.partitions.into_iter().map(partition_from_wire) {
                    if tx.send(Ok(partition)).await.is_err() {
                        return Ok(ForwardOutcome::Abandoned);
                    }
                }
                // Re-armed AFTER the hand-off: time spent waiting on a slow
                // consumer is not the replica's silence.
                data_deadline = tokio::time::Instant::now() + no_data_deadline;
            }
            Message::RangeReadStreamHeartbeat(bytes) => {
                let _heartbeat = bincode::deserialize::<RangeReadStreamHeartbeatPayload>(&bytes)
                    .map_err(|e| {
                        StreamConsumeError::Decode(Box::new(
                            crate::coordinator::stream_consumer::StreamDecodeFailure {
                                request_id,
                                which: "RangeReadStreamHeartbeat",
                                message: e.to_string(),
                            },
                        ))
                    })?;
            }
            Message::RangeReadStreamDone(bytes) => {
                let done =
                    bincode::deserialize::<RangeReadStreamDonePayload>(&bytes).map_err(|e| {
                        StreamConsumeError::Decode(Box::new(
                            crate::coordinator::stream_consumer::StreamDecodeFailure {
                                request_id,
                                which: "RangeReadStreamDone",
                                message: e.to_string(),
                            },
                        ))
                    })?;
                if done.truncated {
                    tracing::warn!(
                        request_id,
                        "streaming range read: remote replica reported truncated stream"
                    );
                    return Err(StreamConsumeError::TruncatedReplica { request_id });
                }
                resume = done.resume;
                delivered_done += 1;
                data_deadline = tokio::time::Instant::now() + no_data_deadline;
            }
            other => {
                return Err(StreamConsumeError::UnexpectedFrame {
                    msg_type: other.msg_type(),
                });
            }
        }
    }
}

async fn merge_local_and_single_remote_stream(
    storage: std::sync::Arc<ferrosa_storage::StorageEngine>,
    table_id: TableId,
    row_limit: usize,
    projected_regular_ordinals: Option<Vec<u16>>,
    remote: ClusterPartitionStream,
    out_tx: mpsc::Sender<crate::error::Result<Partition>>,
) {
    // `row_limit > 0` only for `LIMIT N` queries with partition-key
    // equality predicates (see `safe_partition_key_filter_row_limit`). Those
    // target specific bounded partitions, so the legacy whole-partition
    // token merge (with a correct PER-PARTITION row cap) is used. The full
    // `SELECT *` path is `row_limit == 0` and takes the fragment-aware
    // streaming merge below, which bounds memory on BOTH replica copies.
    if row_limit > 0 {
        merge_local_and_single_remote_whole(
            storage,
            table_id,
            row_limit,
            projected_regular_ordinals,
            remote,
            out_tx,
        )
        .await;
        return;
    }
    merge_local_and_single_remote_fragmented(
        storage,
        table_id,
        projected_regular_ordinals,
        remote,
        out_tx,
    )
    .await;
}

/// Whole-partition token merge for capped (`row_limit > 0`) reads. The
/// per-partition row cap is applied to the merged partition, which is
/// correct because each side delivers ONE `Partition` per token here.
async fn merge_local_and_single_remote_whole(
    storage: std::sync::Arc<ferrosa_storage::StorageEngine>,
    table_id: TableId,
    row_limit: usize,
    projected_regular_ordinals: Option<Vec<u16>>,
    remote_stream: ClusterPartitionStream,
    out_tx: mpsc::Sender<crate::error::Result<Partition>>,
) {
    let order = match crate::write_path::table_clustering_order(&storage, &table_id) {
        Ok(order) => order,
        Err(e) => {
            // The consumer may already be gone; there is no one else to tell.
            let _ = out_tx.send(Err(e)).await;
            return;
        }
    };
    let local_stream: ClusterPartitionStream = if let Some(wanted) = projected_regular_ordinals {
        Box::pin(
            storage
                .range_iter_projected(&table_id, wanted, None, None, None)
                .map(|item| {
                    item.map_err(ClusterError::Storage)
                        .map(Arc::unwrap_or_clone)
                }),
        )
    } else {
        Box::pin(storage.range_iter(&table_id, None, None).map(|item| {
            item.map_err(ClusterError::Storage)
                .map(Arc::unwrap_or_clone)
        }))
    };
    merge_local_and_single_remote_whole_streams(
        local_stream,
        remote_stream,
        row_limit,
        out_tx,
        order,
    )
    .await;
}

/// Streams-in core of [`merge_local_and_single_remote_whole`], split out so the
/// merge is unit-testable without a `StorageEngine`.
async fn merge_local_and_single_remote_whole_streams(
    mut local_stream: ClusterPartitionStream,
    mut remote_stream: ClusterPartitionStream,
    row_limit: usize,
    out_tx: mpsc::Sender<crate::error::Result<Partition>>,
    order: ferrosa_common::ClusteringComparator,
) {
    let mut local_next = next_fragment_bounded(&mut local_stream, "whole-merge").await;
    let mut remote_next = next_fragment_bounded(&mut remote_stream, "whole-merge").await;

    loop {
        match (local_next.take(), remote_next.take()) {
            (None, None) => return,
            (Some(Err(err)), _) => {
                let _ = out_tx.send(Err(err)).await;
                return;
            }
            (_, Some(Err(err))) => {
                let _ = out_tx.send(Err(err)).await;
                return;
            }
            (Some(Ok(local)), None) => {
                if out_tx
                    .send(Ok(apply_row_limit(local, row_limit)))
                    .await
                    .is_err()
                {
                    return;
                }
                local_next = next_fragment_bounded(&mut local_stream, "whole-merge").await;
            }
            (None, Some(Ok(remote))) => {
                if out_tx
                    .send(Ok(apply_row_limit(remote, row_limit)))
                    .await
                    .is_err()
                {
                    return;
                }
                remote_next = next_fragment_bounded(&mut remote_stream, "whole-merge").await;
            }
            (Some(Ok(local)), Some(Ok(remote))) => {
                let local_token = local.key.token.0;
                let remote_token = remote.key.token.0;
                if local_token < remote_token {
                    if out_tx
                        .send(Ok(apply_row_limit(local, row_limit)))
                        .await
                        .is_err()
                    {
                        return;
                    }
                    local_next = next_fragment_bounded(&mut local_stream, "whole-merge").await;
                    remote_next = Some(Ok(remote));
                } else if remote_token < local_token {
                    if out_tx
                        .send(Ok(apply_row_limit(remote, row_limit)))
                        .await
                        .is_err()
                    {
                        return;
                    }
                    local_next = Some(Ok(local));
                    remote_next = next_fragment_bounded(&mut remote_stream, "whole-merge").await;
                } else {
                    let merged =
                        ferrosa_storage::merge::merge_partitions(vec![local, remote], &order);
                    if out_tx
                        .send(Ok(apply_row_limit(merged, row_limit)))
                        .await
                        .is_err()
                    {
                        return;
                    }
                    local_next = next_fragment_bounded(&mut local_stream, "whole-merge").await;
                    remote_next = next_fragment_bounded(&mut remote_stream, "whole-merge").await;
                }
            }
        }
    }
}

/// A peekable cursor over a fragmented partition stream (the local engine
/// stream or the remote replica's forwarded stream). Each upstream item is a
/// `<= K`-row `Partition` fragment; fragments of one partition key arrive
/// consecutively in clustering order, and the FIRST fragment of a key carries
/// the partition header (`deletion` + `static_row`).
///
/// The cursor keeps ONE peeked fragment at a time, so resident memory is
/// `O(K)` rows — a wide partition is never buffered whole.
struct FragmentCursor<S> {
    stream: S,
    /// For a LOCAL engine stream, its producer's admission record: whether it was
    /// ever granted a slot, and how long it held one. `None` for a remote source,
    /// which carries its own watchdog (t_4b7d9c72).
    admission: Option<ferrosa_storage::store::ScanAdmission>,
    /// The peeked-but-not-yet-consumed next fragment. `None` once primed and
    /// exhausted.
    peeked: Option<Partition>,
    primed: bool,
    done: bool,
}

/// The merged header (key + deletion + static row) for one partition key.
struct TokenHeader {
    key: ferrosa_common::key::DecoratedKey,
    deletion: ferrosa_sstable::types::DeletionTime,
    static_row: Option<ferrosa_sstable::types::Row>,
}

impl<S> FragmentCursor<S>
where
    S: futures::Stream<Item = Result<Partition, ClusterError>> + Unpin,
{
    fn new(stream: S) -> Self {
        Self {
            stream,
            admission: None,
            peeked: None,
            primed: false,
            done: false,
        }
    }

    /// Ensure `self.peeked` holds the next fragment (if any). Returns `Err`
    /// on upstream error or when the FIRST fragment does not arrive within
    /// [`DEFAULT_MERGE_SOURCE_FRAGMENT_TIMEOUT`].
    ///
    /// The first fragment is bounded because the merge awaits sources in order:
    /// an unbounded wait here silently stalls every source behind this one, and
    /// the local engine stream has no idle watchdog of its own. A source that
    /// produces nothing within the budget is reported as a loud, retryable
    /// error naming the condition -- never as an unbounded wait, because the
    /// caller cannot distinguish "still scanning" from "wedged".
    async fn ensure_peeked(&mut self) -> Result<(), ClusterError> {
        if self.primed || self.done {
            return Ok(());
        }
        match next_fragment_bounded_with_admission(
            &mut self.stream,
            "fragment-merge",
            self.admission.as_ref(),
        )
        .await
        {
            None => self.done = true,
            Some(Err(e)) => return Err(e),
            Some(Ok(p)) => self.peeked = Some(p),
        }
        self.primed = true;
        Ok(())
    }

    /// Box the underlying stream into a type-erased `FragmentCursor`, so
    /// heterogeneous sources (local engine stream + remote receivers) can be
    /// collected into a single `Vec<FragmentCursor<BoxedFragmentStream>>` and
    /// fed to [`run_fragment_merge_nway`].
    ///
    /// The cursor must be freshly constructed (un-primed): boxing a cursor that
    /// already holds a peeked fragment would silently drop it. All call sites
    /// box right after [`FragmentCursor::new`].
    fn boxed(self) -> FragmentCursor<BoxedFragmentStream>
    where
        S: Send + 'static,
    {
        debug_assert!(
            !self.primed && self.peeked.is_none() && !self.done,
            "FragmentCursor::boxed requires an un-primed cursor"
        );
        FragmentCursor {
            stream: Box::pin(self.stream),
            admission: self.admission,
            peeked: None,
            primed: false,
            done: false,
        }
    }

    /// Token of the next fragment, or `None` at end-of-stream.
    async fn peek_token(&mut self) -> Result<Option<i64>, ClusterError> {
        self.ensure_peeked().await?;
        Ok(self.peeked.as_ref().map(|p| p.key.token.0))
    }

    /// Consume the next fragment for `token`, returning its `(header_if_first,
    /// rows)`. The header is `Some` only on the FIRST fragment of the token
    /// (detected by the fragment carrying a header — equivalently, the first
    /// fragment popped for a token in this cursor since the previous token).
    /// Returns `Ok(None)` when the next fragment belongs to a different token
    /// or the stream ended.
    async fn take_fragment_for(
        &mut self,
        token: i64,
        first: bool,
    ) -> Result<Option<(Option<TokenHeader>, Vec<Arc<ferrosa_sstable::types::Row>>)>, ClusterError>
    {
        self.ensure_peeked().await?;
        match self.peeked.as_ref() {
            Some(p) if p.key.token.0 == token => {
                let p = self.peeked.take().expect("checked Some");
                self.primed = false;
                let header = if first {
                    Some(TokenHeader {
                        key: p.key,
                        deletion: p.deletion,
                        static_row: p.static_row,
                    })
                } else {
                    None
                };
                Ok(Some((header, p.rows)))
            }
            _ => Ok(None),
        }
    }
}

/// A row puller over one side's fragments for a single token. Pulls rows in
/// clustering order, transparently advancing across that token's fragments,
/// and captures the token header on the first fragment. Holds at most one
/// fragment's rows (`<= K`) resident.
///
/// The merge pairs rows by walking every source in the table's clustering
/// `order`, so the puller guarantees its source IS strictly in that order
/// rather than assuming it (t_f8252859): a replica on a build older than
/// clustering-order version 2 (0.38.10) streams rows in raw byte order. Each
/// fragment is put in order on arrival (one comparison per row when it already
/// is), and a fragment that starts at or below the previous fragment's last row
/// fails the scan loudly: re-sorting across fragments would mean holding the
/// whole partition, which the bounded merge never does.
struct TokenRowPuller<'c, S> {
    cursor: &'c mut FragmentCursor<S>,
    token: i64,
    order: &'c ferrosa_common::ClusteringComparator,
    rows: std::vec::IntoIter<Arc<ferrosa_sstable::types::Row>>,
    /// The last row of the most recent non-empty fragment of this token.
    last: Option<Arc<ferrosa_sstable::types::Row>>,
    first: bool,
    exhausted: bool,
    header: Option<TokenHeader>,
}

impl<'c, S> TokenRowPuller<'c, S>
where
    S: futures::Stream<Item = Result<Partition, ClusterError>> + Unpin,
{
    /// Begin pulling `token`'s rows from `cursor`, consuming the first
    /// fragment so the header is available immediately.
    async fn begin(
        cursor: &'c mut FragmentCursor<S>,
        token: i64,
        order: &'c ferrosa_common::ClusteringComparator,
    ) -> Result<TokenRowPuller<'c, S>, ClusterError> {
        let (header, rows) = match cursor.take_fragment_for(token, true).await? {
            Some((h, rows)) => (h, rows),
            None => (None, Vec::new()),
        };
        let mut puller = TokenRowPuller {
            cursor,
            token,
            order,
            rows: Vec::new().into_iter(),
            last: None,
            first: false,
            exhausted: false,
            header,
        };
        puller.load_fragment(rows)?;
        Ok(puller)
    }

    /// Make `rows` the current fragment, in strict clustering order, after
    /// checking it continues the previous fragment of this token.
    fn load_fragment(
        &mut self,
        mut rows: Vec<Arc<ferrosa_sstable::types::Row>>,
    ) -> Result<(), ClusterError> {
        ferrosa_storage::merge::ensure_rows_strictly_ordered(&mut rows, self.order);
        if let (Some(previous), Some(next)) = (self.last.as_ref(), rows.first()) {
            if !self
                .order
                .compare(&next.clustering, &previous.clustering)
                .is_gt()
            {
                return Err(ClusterError::Internal(format!(
                    "streaming range read: a replica streamed the partition at token {} out of \
                     clustering order across fragments (a replica on a build older than \
                     clustering-order version 2, such as 0.38.10, streams raw byte order); \
                     refusing to merge it rather than return duplicated or misordered rows \
                     (t_f8252859)",
                    self.token
                )));
            }
        }
        if let Some(last) = rows.last() {
            self.last = Some(Arc::clone(last));
        }
        self.rows = rows.into_iter();
        Ok(())
    }

    fn take_header(&mut self) -> Option<TokenHeader> {
        self.header.take()
    }

    /// Next row of this token, or `None` when the token is exhausted.
    async fn next_row(&mut self) -> Result<Option<Arc<ferrosa_sstable::types::Row>>, ClusterError> {
        loop {
            if let Some(row) = self.rows.next() {
                return Ok(Some(row));
            }
            if self.exhausted {
                return Ok(None);
            }
            match self
                .cursor
                .take_fragment_for(self.token, self.first)
                .await?
            {
                Some((_, rows)) => self.load_fragment(rows)?,
                None => {
                    self.exhausted = true;
                    return Ok(None);
                }
            }
        }
    }
}

/// Fragment-aware, memory-bounded streaming merge of the LOCAL fragmented
/// stream and the single REMOTE replica's fragmented stream.
///
/// Both sides arrive as `<= K`-row `Partition` fragments. This performs a
/// token-ordered, then clustering-ordered, 2-way row merge and RE-EMITS
/// `<= K`-row fragments, so a single wide partition is never materialised on
/// either side. Correctness mirrors `range_merger::next_fragment` and the
/// whole-partition `merge_partitions(vec![local, remote], &ferrosa_common::ClusteringComparator::from_types(["blob"]))`:
///
/// - Per token, merged partition deletion is the max `marked_for_delete_at`
///   across replicas; the static row is cell-merged via `merge::merge_rows`
///   then partition-deletion-suppressed.
/// - Rows sharing a clustering key are folded with `merge::merge_rows`
///   (cell-level LWW).
/// - Deletion suppression is applied per row exactly as
///   `merge::apply_deletions`. Since each replica already delivers
///   deletion-suppressed rows, re-running suppression is idempotent.
async fn merge_local_and_single_remote_fragmented(
    storage: std::sync::Arc<ferrosa_storage::StorageEngine>,
    table_id: TableId,
    projected_regular_ordinals: Option<Vec<u16>>,
    remote_stream: ClusterPartitionStream,
    out_tx: mpsc::Sender<crate::error::Result<Partition>>,
) {
    let order = match crate::write_path::table_clustering_order(&storage, &table_id) {
        Ok(order) => order,
        Err(e) => {
            // The consumer may already be gone; there is no one else to tell.
            let _ = out_tx.send(Err(e)).await;
            return;
        }
    };
    // The local engine stream carries its producer's admission record, so a
    // budget that expires while the scan is still QUEUED is reported as
    // scheduler starvation rather than as an unproductive source (t_4b7d9c72).
    let (local_stream, admission): (ClusterPartitionStream, _) =
        if let Some(wanted) = projected_regular_ordinals {
            let (stream, admission) = storage
                .range_iter_projected_fragmented_with_admission(&table_id, wanted, None, None);
            (
                Box::pin(stream.map(|item| {
                    item.map_err(ClusterError::Storage)
                        .map(Arc::unwrap_or_clone)
                })),
                admission,
            )
        } else {
            (
                Box::pin(
                    storage
                        .range_iter_fragmented(&table_id, None, None)
                        .map(|item| {
                            item.map_err(ClusterError::Storage)
                                .map(Arc::unwrap_or_clone)
                        }),
                ),
                None,
            )
        };
    let mut local = FragmentCursor::new(local_stream);
    local.admission = admission;
    let remote = FragmentCursor::new(remote_stream);
    let k = super::stream_request_handler::stream_chunk_row_cap();
    run_fragment_merge(local, remote, k, out_tx, order).await;
}

/// Fold one source's partition header (`deletion` + `static_row`) into the
/// running merged header for a token. Mirrors the per-token header merge in
/// [`merge_partitions`](ferrosa_storage::merge::merge_partitions): partition
/// deletion is the max `marked_for_delete_at`, the static row is cell-merged
/// via [`merge::merge_rows`](ferrosa_storage::merge::merge_rows).
fn fold_token_header(dst: &mut Option<TokenHeader>, src: Option<TokenHeader>) {
    let Some(src) = src else { return };
    match dst {
        None => *dst = Some(src),
        Some(d) => {
            if src.deletion.marked_for_delete_at > d.deletion.marked_for_delete_at {
                d.deletion = src.deletion;
            }
            d.static_row = match (d.static_row.take(), src.static_row) {
                (None, None) => None,
                (Some(r), None) | (None, Some(r)) => Some(r),
                (Some(a), Some(b)) => Some(ferrosa_storage::merge::merge_rows(a, b)),
            };
        }
    }
}

/// Apply partition-deletion suppression to the merged static row, exactly as
/// `ferrosa_storage::merge::apply_deletions`: when the partition is deleted,
/// static cells older than the deletion are dropped and an emptied static row
/// collapses to `None`.
fn suppress_static_under_partition_deletion(header: &mut TokenHeader) {
    if header.deletion.is_live() {
        return;
    }
    if let Some(sr) = header.static_row.as_mut() {
        let cut = header.deletion.marked_for_delete_at;
        sr.cells.retain(|(_c, cell)| cell.timestamp >= cut);
        if sr.cells.is_empty() {
            header.static_row = None;
        }
    }
}

/// Apply per-row deletion suppression, mirroring
/// `ferrosa_storage::merge::apply_deletions`. Returns `true` if the row survives
/// (caller emits it), `false` if it is suppressed by the partition tombstone.
fn suppress_row_deletions(
    row: &mut Arc<ferrosa_sstable::types::Row>,
    partition_deleted: bool,
    partition_cut: i64,
) -> bool {
    if partition_deleted && row.primary_key_liveness.timestamp < partition_cut {
        return false;
    }
    let cut = row.deletion.marked_for_delete_at;
    // Copy on write only a shared row that actually loses a cell.
    if !row.deletion.is_live() && row.cells.iter().any(|(_c, cell)| cell.timestamp < cut) {
        Arc::make_mut(row)
            .cells
            .retain(|(_c, cell)| cell.timestamp >= cut);
    }
    true
}

/// N-way fragment-aware streaming merge core, generalising
/// [`run_fragment_merge`] to an arbitrary number of homogeneous fragment-stream
/// cursors (one per replica). See [`merge_local_and_single_remote_fragmented`]
/// for the per-token correctness contract; the same rules hold across N sources
/// because [`merge::merge_rows`](ferrosa_storage::merge::merge_rows) is an
/// order-independent cell-level LWW fold, so folding same-clustering rows from
/// any subset of sources in any order yields the byte-identical result as
/// [`merge_partitions`](ferrosa_storage::merge::merge_partitions).
///
/// Resident set is `O(num_sources + k)`: each cursor holds at most one peeked
/// `<= k`-row fragment, and the merge buffers at most `k` output rows plus one
/// head row per live source before emitting a bounded fragment.
async fn run_fragment_merge_nway<S>(
    cursors: Vec<FragmentCursor<S>>,
    k: usize,
    out_tx: mpsc::Sender<crate::error::Result<Partition>>,
    order: ferrosa_common::ClusteringComparator,
) where
    S: futures::Stream<Item = Result<Partition, ClusterError>> + Unpin,
{
    // The merge parks in `FragmentCursor::ensure_peeked` (`stream.next().await`)
    // whenever a source has neither yielded its next fragment nor closed — which
    // is exactly what a still-scanning remote producer does after it emits its
    // flow-control window and parks between batches. In that state the merge
    // only ever observes consumer abandonment through `out_tx.send` (via
    // `send_or_abort` / `try_or_forward`), and it never reaches a send. A page
    // abandoned while the merge is parked on a stalled source would therefore
    // deadlock: the merge waits on `remote_rx.recv()` while that replica's
    // forwarder waits on `remote_tx.closed()`, which only fires once the merge
    // drops its cursor. Racing the whole merge against `out_tx.closed()` breaks
    // the wait — when the consumer drops the merged stream this returns, the
    // cursors (and their `remote_rx`) drop, and each forwarder observes
    // `tx.closed()` and fires `RangeReadStreamCancel` (t_3fc6be3c). `closed()`
    // stays pending for the whole scan while the consumer is reading, so this is
    // inert on the normal path.
    tokio::select! {
        biased;
        _ = out_tx.closed() => {}
        _ = run_fragment_merge_nway_inner(cursors, k, &out_tx, &order) => {}
    }
}

async fn run_fragment_merge_nway_inner<S>(
    cursors: Vec<FragmentCursor<S>>,
    k: usize,
    out_tx: &mpsc::Sender<crate::error::Result<Partition>>,
    order: &ferrosa_common::ClusteringComparator,
) where
    S: futures::Stream<Item = Result<Partition, ClusterError>> + Unpin,
{
    macro_rules! send_or_abort {
        ($item:expr) => {
            if out_tx.send($item).await.is_err() {
                return;
            }
        };
    }
    macro_rules! try_or_forward {
        ($e:expr) => {
            match $e {
                Ok(v) => v,
                Err(err) => {
                    let _ = out_tx.send(Err(err)).await;
                    return;
                }
            }
        };
    }

    let mut cursors = cursors;

    loop {
        // Smallest token across all live sources, and which sources hold it.
        let mut min_token: Option<i64> = None;
        for c in cursors.iter_mut() {
            let t = try_or_forward!(c.peek_token().await);
            if let Some(t) = t {
                min_token = Some(match min_token {
                    Some(m) => m.min(t),
                    None => t,
                });
            }
        }
        let Some(token) = min_token else {
            return;
        };

        // Begin a row puller for every source holding `token`. The puller
        // consumes the source's first fragment for the token and captures its
        // header. Sources without the token are skipped (puller is `None`).
        let mut pullers: Vec<Option<TokenRowPuller<'_, S>>> = Vec::with_capacity(cursors.len());
        for c in cursors.iter_mut() {
            let has = try_or_forward!(c.peek_token().await) == Some(token);
            if has {
                pullers.push(Some(try_or_forward!(
                    TokenRowPuller::begin(c, token, order).await
                )));
            } else {
                pullers.push(None);
            }
        }

        // Merge the headers across all participating sources.
        let mut header: Option<TokenHeader> = None;
        for p in pullers.iter_mut().flatten() {
            fold_token_header(&mut header, p.take_header());
        }
        let mut header = header.expect("token present implies at least one header");

        suppress_static_under_partition_deletion(&mut header);
        let partition_deleted = !header.deletion.is_live();
        let partition_cut = header.deletion.marked_for_delete_at;

        // Prime one head row per live source.
        let mut heads: Vec<Option<Arc<ferrosa_sstable::types::Row>>> =
            Vec::with_capacity(pullers.len());
        for p in pullers.iter_mut() {
            let head = match p {
                Some(puller) => try_or_forward!(puller.next_row().await),
                None => None,
            };
            heads.push(head);
        }

        let mut out_rows: Vec<Arc<ferrosa_sstable::types::Row>> = Vec::with_capacity(k);
        let mut first_fragment = true;

        loop {
            // Smallest clustering across all live heads.
            let mut smallest: Option<&[u8]> = None;
            for h in heads.iter() {
                if let Some(r) = h.as_ref() {
                    if smallest
                        .map(|c| order.compare(&r.clustering, c).is_lt())
                        .unwrap_or(true)
                    {
                        smallest = Some(r.clustering.as_slice());
                    }
                }
            }
            let Some(ck) = smallest.map(|c| c.to_vec()) else {
                break;
            };

            // Fold every source whose head matches `ck`, advancing those
            // sources. `merge_rows` is order-independent, so left-fold across
            // the participating sources reproduces `merge_partitions`.
            let mut merged: Option<Arc<ferrosa_sstable::types::Row>> = None;
            for (i, head) in heads.iter_mut().enumerate() {
                if head.as_ref().map(|r| r.clustering == ck).unwrap_or(false) {
                    let row = head.take().expect("matched head");
                    merged = Some(match merged.take() {
                        Some(prev) => ferrosa_storage::merge::merge_shared_rows(prev, row),
                        None => row,
                    });
                    if let Some(puller) = pullers[i].as_mut() {
                        *head = try_or_forward!(puller.next_row().await);
                    }
                }
            }
            let mut row = merged.expect("a head matched the smallest clustering");

            if !suppress_row_deletions(&mut row, partition_deleted, partition_cut) {
                continue;
            }
            out_rows.push(row);

            if out_rows.len() >= k {
                let frag = build_out_fragment(&mut header, &mut first_fragment, &mut out_rows);
                send_or_abort!(Ok(frag));
            }
        }

        // Final fragment for this token: sent when rows remain, or when no
        // fragment has carried the header yet, so an empty / fully suppressed
        // partition still yields its header exactly once. A partition whose
        // last fragment was exactly full sends nothing more: an empty trailing
        // fragment would read as a second item for the same key (t_1cd6a2a4).
        if first_fragment || !out_rows.is_empty() {
            let frag = build_out_fragment(&mut header, &mut first_fragment, &mut out_rows);
            send_or_abort!(Ok(frag));
        }
    }
}

/// 2-way fragment-aware streaming merge core, generic over the two fragment
/// stream cursors so it can be unit-tested with in-memory streams. See
/// [`merge_local_and_single_remote_fragmented`] for the correctness contract.
///
/// This is exactly the `N == 2` case of [`run_fragment_merge_nway`]: both
/// cursors are type-erased via [`FragmentCursor::boxed`] and merged through the
/// shared N-way core, so the 2-way and N-way paths share identical semantics by
/// construction. The cursors must be freshly constructed (un-primed) — every
/// call site boxes right after [`FragmentCursor::new`].
async fn run_fragment_merge<L, R>(
    local: FragmentCursor<L>,
    remote: FragmentCursor<R>,
    k: usize,
    out_tx: mpsc::Sender<crate::error::Result<Partition>>,
    order: ferrosa_common::ClusteringComparator,
) where
    L: futures::Stream<Item = Result<Partition, ClusterError>> + Unpin + Send + 'static,
    R: futures::Stream<Item = Result<Partition, ClusterError>> + Unpin + Send + 'static,
{
    run_fragment_merge_nway(vec![local.boxed(), remote.boxed()], k, out_tx, order).await;
}

/// Build one output fragment, draining `out_rows`. The FIRST fragment of a
/// token carries the merged header (`deletion` + `static_row`); subsequent
/// fragments carry `LIVE` / `None` so the CQL bridge never double-applies
/// them.
fn build_out_fragment(
    header: &mut TokenHeader,
    first_fragment: &mut bool,
    out_rows: &mut Vec<Arc<ferrosa_sstable::types::Row>>,
) -> Partition {
    let rows = std::mem::take(out_rows);
    if *first_fragment {
        *first_fragment = false;
        Partition {
            key: header.key.clone(),
            deletion: header.deletion,
            static_row: header.static_row.take(),
            rows,
        }
    } else {
        Partition {
            key: header.key.clone(),
            deletion: ferrosa_sstable::types::DeletionTime::LIVE,
            static_row: None,
            rows,
        }
    }
}

/// Fan out a `RangeReadStreamRequest` to each remote replica in `remotes`,
/// spawning one forwarder task per replica that drains the StreamRouter
/// receiver into a bounded per-replica `mpsc` channel. Returns one boxed
/// fragment stream per replica that was successfully fired to, plus the count
/// of fire failures. Each returned stream is memory-bounded by
/// `STREAM_RECEIVER_BUFFER` (back-pressures the inbound dispatch).
///
/// `start_key`, when `Some`, is shipped as the inclusive lower bound so each
/// remote streams only the resumed suffix of the range (see
/// [`RangeReadStreamRequestPayload::start_key`]).
///
/// At least one returned stream is required by the caller for a multi-replica
/// merge; if every fire fails the caller surfaces an error rather than
/// returning a partial scan.
struct RemoteFanout {
    streams: Vec<ClusterPartitionStream>,
    fire_failures: usize,
    /// The most recent fire error, so a refusal names its cause.
    last_error: Option<String>,
}

/// Immutable strategy carried by range APIs. Scalar callers retain SimpleStrategy semantics.
#[derive(Clone, Debug)]
pub struct RangeReadStrategy(ReplicationStrategy, Option<Arc<crate::ring::TokenRing>>);

impl RangeReadStrategy {
    pub(crate) fn on(mut self, ring: Option<&Arc<crate::ring::TokenRing>>) -> Self {
        self.1 = ring.map(Arc::clone);
        self
    }
}

impl From<usize> for RangeReadStrategy {
    fn from(replication_factor: usize) -> Self {
        Self(ReplicationStrategy::Simple { replication_factor }, None)
    }
}

impl From<&ReplicationStrategy> for RangeReadStrategy {
    fn from(strategy: &ReplicationStrategy) -> Self {
        Self(strategy.clone(), None)
    }
}

struct RangeCertificate {
    strategy: ReplicationStrategy,
    cl: crate::consistency::ConsistencyLevel,
    origin: String,
    local_host: uuid::Uuid,
    // Each distinct token ownership scope must independently meet the CL.
    scopes: Vec<Vec<(uuid::Uuid, String)>>,
}

impl RangeCertificate {
    fn satisfied(&self, admitted: &std::collections::HashSet<uuid::Uuid>) -> bool {
        !self.scopes.is_empty()
            && self.scopes.iter().all(|scope| {
                let count_in_dc = |dc: &str| {
                    scope
                        .iter()
                        .filter(|(host, replica_dc)| replica_dc == dc && admitted.contains(host))
                        .count()
                };
                if self.cl == crate::ConsistencyLevel::DcQuorum {
                    // A range read at DC_QUORUM is satisfied scope by scope inside the origin
                    // datacenter; it does not also require the write-side datacenter and node
                    // quorums.
                    return super::dc_quorum::local_progress(
                        &self.strategy,
                        &self.origin,
                        count_in_dc,
                    )
                    .satisfied();
                }
                super::dc_quorum::progress(
                    self.cl,
                    &self.strategy,
                    &self.origin,
                    scope
                        .iter()
                        .filter(|(host, _)| admitted.contains(host))
                        .count(),
                    |dc| {
                        scope
                            .iter()
                            .filter(|(host, replica_dc)| {
                                replica_dc == dc && admitted.contains(host)
                            })
                            .count()
                    },
                )
                .satisfied()
            })
    }
}

/// The remote replicas a range scan may read, in ring order, and how many of
/// them the consistency level needs beyond the local read.
///
/// `candidates` holds every remote, not only the first `needed`: when one
/// cannot be reached the fan-out moves on to the next, so QUORUM with one of
/// three RF=3 replicas down still reads from a live one (t_7c01df7e).
struct RangeReadReplicas {
    candidates: Vec<(uuid::Uuid, String)>,
    // Scalar source count, or 0/local and 2/N-way selection hints for a certificate.
    // NTS admission is determined exclusively by the per-token certificate.
    needed: usize,
    certificate: Option<RangeCertificate>,
}

/// Per-replica windowed continuation forwarder (t_a0f922a3 mode 2).
///
/// One logical replica stream is a SEQUENCE of bounded window requests: each
/// request asks the producer for at most `window_chunks` chunk frames; the
/// producer's Done carries a resume position when more data remains, and the
/// next request is fired only after the consumer has drained the previous
/// window (the forward loop below returns when the window's Done arrives, and
/// every chunk it forwards goes through the bounded, consumer-paced
/// `remote_tx`). Un-drained frames at the route can therefore never exceed
/// one window — the fail-loud `ChannelFull` route close cannot fire on a slow
/// consumer, no matter how large the scan is. Memory stays bounded and no
/// server-side result cap is involved.
struct WindowedReplicaForwarder {
    router: Arc<ferrosa_net::stream_router::StreamRouter>,
    peers: Arc<ferrosa_net::peer::PeerManager>,
    next_request_id: Arc<std::sync::atomic::AtomicU32>,
    host_id: uuid::Uuid,
    keyspace: String,
    table: String,
    wanted: Option<Vec<u16>>,
    index_name: Option<String>,
    index_key: Option<Vec<u8>>,
    /// `Some(pk)` for a keyed index read: every window is an
    /// `IndexReadInPartitionStreamRequest` scoped to this partition rather
    /// than a global index or range request.
    keyed_partition: Option<Vec<u8>>,
    window_chunks: u32,
    /// The columns `wanted` and the replica's rows are numbered by. Taken once,
    /// so every window of the stream uses the same numbers.
    layout: Arc<ferrosa_storage::column_layout::ColumnLayout>,
    /// Set true ONLY when this replica's logical stream ends for a reason that
    /// makes a silent `remote_tx` close SAFE for the merge to read as "this
    /// source is done": either the producer signalled genuine exhaustion
    /// (`Completed { resume: None }`) or the consumer deliberately abandoned the
    /// merged output (a paged read filled its page). Any OTHER termination
    /// leaves this false, and the source's stream wrapper turns the resulting
    /// channel close into a LOUD error rather than letting the merge conclude
    /// the scan is complete while rows may remain (t_a0f922a3 bug #2, fail-loud).
    clean_end: Arc<std::sync::atomic::AtomicBool>,
}

impl WindowedReplicaForwarder {
    /// The request message for one window starting at the given resume
    /// position: the keyed index request when this forwarder is scoped to a
    /// partition, otherwise the range/global-index stream request.
    fn window_request(
        &self,
        request_id: u32,
        start_key: Option<Vec<u8>>,
        start_clustering: Option<Vec<u8>>,
    ) -> crate::error::Result<Message> {
        let Some(partition_key) = &self.keyed_partition else {
            return self
                .encode_request(request_id, start_key, start_clustering)
                .map(Message::RangeReadStreamRequest);
        };
        if start_key.as_ref().is_some_and(|key| key != partition_key) {
            return Err(ClusterError::Internal(
                "keyed index stream: a window ended outside its partition".into(),
            ));
        }
        let (Some(index_name), Some(index_key)) = (&self.index_name, &self.index_key) else {
            return Err(ClusterError::Internal(
                "keyed index stream: forwarder has no index to read".into(),
            ));
        };
        let payload = crate::raft::handlers::IndexReadInPartitionStreamRequestPayload {
            request_id,
            keyspace: self.keyspace.clone(),
            table: self.table.clone(),
            index_name: index_name.clone(),
            index_key: index_key.clone(),
            partition_key: partition_key.clone(),
            after_clustering: start_clustering,
            max_chunks: self.window_chunks,
        };
        crate::row_layout::encode_with_layout(&payload, &self.layout)
            .map(Message::IndexReadInPartitionStreamRequest)
            .map_err(|e| ClusterError::Internal(format!("keyed index stream: encode request: {e}")))
    }

    fn encode_request(
        &self,
        request_id: u32,
        start_key: Option<Vec<u8>>,
        start_clustering: Option<Vec<u8>>,
    ) -> crate::error::Result<Bytes> {
        let req_payload = RangeReadStreamRequestPayload {
            request_id,
            keyspace: self.keyspace.clone(),
            table: self.table.clone(),
            index_name: self.index_name.clone(),
            index_key: self.index_key.clone(),
            projected_regular_ordinals: self.wanted.clone(),
            start_key,
            start_clustering,
            max_chunks: self.window_chunks,
        };
        crate::row_layout::encode_with_layout(&req_payload, &self.layout).map_err(|e| {
            ClusterError::Internal(format!("streaming range read: encode request: {e}"))
        })
    }

    /// Drive the logical stream across window continuations. `request_id` /
    /// `receiver` belong to the already-fired FIRST window.
    async fn run(
        self,
        mut request_id: u32,
        mut receiver: mpsc::Receiver<Message>,
        remote_tx: mpsc::Sender<crate::error::Result<Partition>>,
    ) {
        loop {
            let outcome =
                forward_remote_range_stream(receiver, request_id, 1, remote_tx.clone()).await;
            self.router.unregister(request_id);

            let resume = match outcome {
                // The ONLY clean end-of-this-replica signal: the producer's Done
                // carried no resume position, so this replica's local range is
                // genuinely exhausted. Mark the clean-end flag so the source's
                // stream wrapper lets the merge read the coming `remote_tx` close
                // as "this source is done".
                ForwardOutcome::Completed { resume: None } => {
                    self.clean_end
                        .store(true, std::sync::atomic::Ordering::Release);
                    return; // scan complete for this replica
                }
                ForwardOutcome::Completed {
                    resume: Some(resume),
                } => resume,
                // Failed: `forward_remote_range_stream` already delivered a loud
                // error to the consumer (or discarded + counted it because the
                // consumer had already gone). Either way the consumer saw the
                // failure or is not waiting; the close is NOT a clean end, so
                // leave `clean_end` false — the wrapper's fallback error only
                // fires if no error reached the consumer. Cancel the producer.
                ForwardOutcome::Failed => {
                    fire_stream_cancel(&self.peers, self.host_id, request_id, outcome).await;
                    return;
                }
                // Abandoned: the consumer dropped the merged output on purpose (a
                // paged read filled its page). Completeness of THIS scan is no
                // longer the source's concern — mark clean-end so the wrapper
                // does not manufacture a spurious error, then cancel the
                // producer.
                ForwardOutcome::Abandoned => {
                    self.clean_end
                        .store(true, std::sync::atomic::Ordering::Release);
                    fire_stream_cancel(&self.peers, self.host_id, request_id, outcome).await;
                    return;
                }
            };

            // Window boundary with data still remaining (`resume: Some`). If the
            // consumer has dropped the merged output the continuation would be
            // read by nobody — deliberate abandon, mark clean-end and return.
            // Otherwise we MUST fire the continuation: silently ending here would
            // close `remote_tx` with data remaining, and the merge would read
            // that as genuine exhaustion — a silent partial (t_a0f922a3 bug #2).
            if remote_tx.is_closed() {
                self.clean_end
                    .store(true, std::sync::atomic::Ordering::Release);
                return;
            }

            forwarder_diag::CONTINUATIONS_FIRED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            request_id = self
                .next_request_id
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            receiver = self.router.register(request_id, STREAM_RECEIVER_BUFFER);
            let request = match self.window_request(
                request_id,
                Some(resume.partition_key),
                Some(resume.clustering),
            ) {
                Ok(request) => request,
                Err(e) => {
                    self.router.unregister(request_id);
                    let _ = remote_tx.send(Err(e)).await;
                    return;
                }
            };
            if let Err(e) = self.peers.fire(self.host_id, request, Lane::Bulk).await {
                // A continuation fire failure mid-scan is a hard, loud error:
                // the consumer already holds a prefix, so silently ending the
                // stream here would return PARTIAL data as success.
                self.router.unregister(request_id);
                let _ = remote_tx
                    .send(Err(ClusterError::Internal(format!(
                        "streaming range read: window continuation fire to {} failed: {e}",
                        self.host_id
                    ))))
                    .await;
                return;
            }
        }
    }
}

/// Wrap a per-replica forwarder's `remote_rx` so the N-way merge can only read a
/// stream end as "this source is exhausted" when the forwarder set `clean_end`.
///
/// The merge concludes the whole scan is complete once every source's stream
/// ends. A source stream ends when its `remote_tx` (all clones) drop. The
/// forwarder sets `clean_end` exactly at the terminations where a silent close
/// is CORRECT (producer signalled genuine exhaustion, or the consumer
/// deliberately abandoned the page). Any OTHER close — a panicked forwarder
/// task, or a future refactor that drops `remote_tx` without either delivering
/// an error or setting the flag — would otherwise vanish into a silent partial.
/// Here it becomes ONE final loud, retryable error so the scan FAILS loudly
/// (t_a0f922a3 bug #2 / fail-loud rule). A forwarder that already delivered its
/// own error item before dropping `remote_tx` (the `Failed` path) is unaffected:
/// the merge sees that error first and this fallback never runs.
fn clean_end_guarded_stream(
    remote_rx: mpsc::Receiver<crate::error::Result<Partition>>,
    clean_end: Arc<std::sync::atomic::AtomicBool>,
    host_id: uuid::Uuid,
) -> impl Stream<Item = crate::error::Result<Partition>> + Send {
    futures::stream::unfold(
        (remote_rx, clean_end, host_id, false),
        |(mut rx, clean_end, host_id, emitted_error)| async move {
            if emitted_error {
                return None;
            }
            match rx.recv().await {
                Some(item) => Some((item, (rx, clean_end, host_id, false))),
                None if clean_end.load(std::sync::atomic::Ordering::Acquire) => None,
                None => {
                    let err = Err(ClusterError::Internal(format!(
                        "streaming range read: replica {host_id} forwarder ended without a \
                         clean terminal signal — failing the scan loudly rather than \
                         returning a silent partial (t_a0f922a3 bug #2)"
                    )));
                    Some((err, (rx, clean_end, host_id, true)))
                }
            }
        },
    )
}

impl ClusterCoordinator {
    /// Fire the first window of one replica's fragment stream and spawn its
    /// windowed continuation forwarder. Returns the bounded, consumer-paced
    /// partition stream for that replica, or `Err` when the initial fire
    /// fails (the caller counts fan-out failures).
    pub(crate) async fn spawn_replica_fragment_stream(
        &self,
        table_id: &TableId,
        host_id: uuid::Uuid,
        projected_regular_ordinals: Option<&[u16]>,
        index: Option<(&str, &[u8])>,
        resume: Option<&ScanResume>,
        window_chunks: u32,
    ) -> crate::error::Result<ClusterPartitionStream> {
        // Guard, not a fallback: the local replica is served by the local engine
        // stream, never over the wire. Reaching here with the local host_id is a
        // caller bug and must fail loudly rather than loop (t_b78e8e9a).
        if host_id == self.peer_manager.local_host_id() {
            return Err(ClusterError::Internal(format!(
                "streaming range read: refusing to fire a stream request to the local host_id \
                 {host_id}; the local replica must be served from the local engine"
            )));
        }
        let forwarder = WindowedReplicaForwarder {
            router: self.stream_router.clone(),
            peers: self.peer_manager.clone(),
            next_request_id: self.next_request_id.clone(),
            host_id,
            keyspace: table_id.keyspace.clone(),
            table: table_id.table.clone(),
            wanted: projected_regular_ordinals.map(|w| w.to_vec()),
            index_name: index.map(|(name, _)| name.to_string()),
            index_key: index.map(|(_, key)| key.to_vec()),
            keyed_partition: None,
            window_chunks,
            layout: self.storage.column_layout(table_id)?,
            clean_end: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        self.launch_windowed_forwarder(
            forwarder,
            resume.map(|r| r.key.key.as_bytes().to_vec()),
            resume.and_then(|r| r.clustering.clone()),
        )
        .await
    }

    /// Open a STREAMING keyed index read of one partition on remote replica
    /// `host_id`: `IndexReadInPartitionStreamRequest` windows of
    /// `STREAM_WINDOW_CHUNKS` frames, each continued from the last row the
    /// previous one delivered once the consumer drains it. Dropping the
    /// returned stream cancels the producer. The peer must have advertised
    /// `CAP_INDEX_PARTITION_STREAM`; the caller checks.
    pub(crate) async fn spawn_replica_keyed_index_stream(
        &self,
        table_id: &TableId,
        host_id: uuid::Uuid,
        index_name: &str,
        index_key: &[u8],
        partition_key: &[u8],
    ) -> crate::error::Result<ClusterPartitionStream> {
        if host_id == self.peer_manager.local_host_id() {
            return Err(ClusterError::Internal(format!(
                "keyed index stream: refusing to fire a stream request to the local host_id \
                 {host_id}; the local replica must be served from the local engine"
            )));
        }
        let forwarder = WindowedReplicaForwarder {
            router: self.stream_router.clone(),
            peers: self.peer_manager.clone(),
            next_request_id: self.next_request_id.clone(),
            host_id,
            keyspace: table_id.keyspace.clone(),
            table: table_id.table.clone(),
            wanted: None,
            index_name: Some(index_name.to_string()),
            index_key: Some(index_key.to_vec()),
            keyed_partition: Some(partition_key.to_vec()),
            window_chunks: STREAM_WINDOW_CHUNKS,
            layout: self.storage.column_layout(table_id)?,
            clean_end: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        self.launch_windowed_forwarder(forwarder, None, None).await
    }

    /// Fire `forwarder`'s first window from the given resume position and
    /// spawn its continuation loop. Returns the bounded, consumer-paced
    /// stream for that replica, or `Err` when the first fire fails.
    async fn launch_windowed_forwarder(
        &self,
        forwarder: WindowedReplicaForwarder,
        start_key: Option<Vec<u8>>,
        start_clustering: Option<Vec<u8>>,
    ) -> crate::error::Result<ClusterPartitionStream> {
        let host_id = forwarder.host_id;
        let clean_end = forwarder.clean_end.clone();
        let request_id = self.next_stream_request_id();
        let receiver = self
            .stream_router
            .register(request_id, STREAM_RECEIVER_BUFFER);
        let request = forwarder
            .window_request(request_id, start_key, start_clustering)
            .inspect_err(|_| self.stream_router.unregister(request_id))?;
        if let Err(e) = self.peer_manager.fire(host_id, request, Lane::Bulk).await {
            self.stream_router.unregister(request_id);
            return Err(ClusterError::Internal(format!(
                "streaming range read: failed to fire request to {host_id}: {e}"
            )));
        }

        let (remote_tx, remote_rx) = mpsc::channel(STREAM_RECEIVER_BUFFER);
        TaskPool::current("range-read-forward").spawn(async move {
            forwarder.run(request_id, receiver, remote_tx).await;
        });

        // Fail-loud terminal guard (t_a0f922a3 bug #2): the N-way merge treats a
        // source's stream ending as "this replica is exhausted". That inference
        // is only safe when the forwarder ended for a clean reason (`clean_end`).
        Ok(Box::pin(clean_end_guarded_stream(
            remote_rx, clean_end, host_id,
        )))
    }

    /// Open a fragment stream to `replicas.needed` remotes, trying the
    /// candidates in ring order and moving past any that cannot be fired to.
    async fn fan_out_remote_fragment_streams(
        &self,
        table_id: &TableId,
        replicas: &RangeReadReplicas,
        projected_regular_ordinals: Option<&[u16]>,
        resume: Option<&ScanResume>,
        window_chunks: u32,
    ) -> crate::error::Result<RemoteFanout> {
        let mut streams: Vec<ClusterPartitionStream> = Vec::with_capacity(replicas.needed);
        let mut fire_failures = 0usize;
        let mut last_error = None;
        let mut admitted = std::collections::HashSet::new();
        if let Some(cert) = &replicas.certificate {
            admitted.insert(cert.local_host);
        }

        for (host_id, _addr) in &replicas.candidates {
            if replicas
                .certificate
                .as_ref()
                .map_or(streams.len() == replicas.needed, |cert| {
                    cert.satisfied(&admitted)
                })
            {
                break;
            }
            match self
                .spawn_replica_fragment_stream(
                    table_id,
                    *host_id,
                    projected_regular_ordinals,
                    None,
                    resume,
                    window_chunks,
                )
                .await
            {
                Ok(stream) => {
                    admitted.insert(*host_id);
                    streams.push(stream);
                }
                Err(e) => {
                    tracing::warn!(
                        peer = %host_id,
                        needed = replicas.needed,
                        candidates = replicas.candidates.len(),
                        "streaming range read: failed to fire request, trying the next replica: {e}"
                    );
                    fire_failures += 1;
                    last_error = Some(e.to_string());
                }
            }
        }

        if replicas
            .certificate
            .as_ref()
            .is_some_and(|cert| !cert.satisfied(&admitted))
        {
            return Err(ClusterError::Internal(format!(
                "streaming range read: partial fan-out does not satisfy the configured consistency level for every token range ({} admitted, {} failed)",
                streams.len(), fire_failures
            )));
        }
        Ok(RemoteFanout {
            streams,
            fire_failures,
            last_error,
        })
    }
}

/// Fire a best-effort `RangeReadStreamCancel` for `request_id` to `host_id`.
///
/// t_3fc6be3c — without this, a consumer that abandons a coordinated stream
/// mid-flight (every paged read does, on every page but the last) leaves the
/// remote producer scanning the WHOLE remaining table and firing chunks onto
/// `Lane::Bulk` for nobody; `pages × replicas` of those starved live streams
/// (heartbeat-defunct connections) and OOM-killed replicas. The producer's
/// request handler observes the `CancellationToken` between batches and stops
/// within one chunk.
///
/// Logged at info on success so a live deploy can verify cancels are actually
/// flowing (the reverted Drop-guard approach silently sent zero), and at warn
/// on failure — the producer then streams until Done or connection teardown,
/// which is degraded-but-visible, never silent.
async fn fire_stream_cancel(
    peers: &ferrosa_net::peer::PeerManager,
    host_id: uuid::Uuid,
    request_id: u32,
    outcome: ForwardOutcome,
) {
    let payload = RangeReadStreamCancelPayload { request_id };
    let body = bincode::serialize(&payload)
        .expect("RangeReadStreamCancelPayload serialization is infallible");
    match peers
        .fire(
            host_id,
            Message::RangeReadStreamCancel(Bytes::from(body)),
            Lane::Bulk,
        )
        .await
    {
        Ok(()) => tracing::info!(
            request_id,
            peer = %host_id,
            ?outcome,
            "streaming range read: stream ended without Done; fired RangeReadStreamCancel to stop the remote producer"
        ),
        Err(e) => tracing::warn!(
            request_id,
            peer = %host_id,
            ?outcome,
            "streaming range read: cancel fire failed — remote producer keeps streaming until Done or disconnect: {e}"
        ),
    }
}

/// Drive a token-aware N-way fragment merge of the LOCAL fragmented stream and
/// one or more REMOTE replica fragment streams, emitting `<= k`-row fragments
/// into `out_tx`. The local stream is resume-bounded by `resume` (partition
/// key + within-partition clustering skip); the remote streams are already
/// resume-bounded at their producers. Resident set is `O(num_sources + k)` —
/// every cursor holds at most one peeked fragment and the merge buffers at
/// most `k` output rows.
async fn merge_local_and_remotes_fragmented(
    storage: std::sync::Arc<ferrosa_storage::StorageEngine>,
    table_id: TableId,
    projected_regular_ordinals: Option<Vec<u16>>,
    resume: Option<ScanResume>,
    remote_streams: Vec<ClusterPartitionStream>,
    out_tx: mpsc::Sender<crate::error::Result<Partition>>,
) {
    let order = match crate::write_path::table_clustering_order(&storage, &table_id) {
        Ok(order) => order,
        Err(e) => {
            // The consumer may already be gone; there is no one else to tell.
            let _ = out_tx.send(Err(e)).await;
            return;
        }
    };
    let start = resume.as_ref().map(|r| r.key.clone());
    let local_stream: ClusterPartitionStream = if let Some(wanted) = projected_regular_ordinals {
        Box::pin(
            storage
                .range_iter_projected_fragmented(&table_id, wanted, start.as_ref(), None)
                .map(|item| {
                    item.map_err(ClusterError::Storage)
                        .map(Arc::unwrap_or_clone)
                }),
        )
    } else {
        Box::pin(
            storage
                .range_iter_fragmented(&table_id, start.as_ref(), None)
                .map(|item| {
                    item.map_err(ClusterError::Storage)
                        .map(Arc::unwrap_or_clone)
                }),
        )
    };
    let local_stream =
        crate::write_path::resume_filtered_stream(local_stream, resume.as_ref(), order.clone());

    let mut cursors: Vec<FragmentCursor<BoxedFragmentStream>> =
        Vec::with_capacity(1 + remote_streams.len());
    cursors.push(FragmentCursor::new(local_stream).boxed());
    for rs in remote_streams {
        cursors.push(FragmentCursor::new(rs).boxed());
    }

    let k = super::stream_request_handler::stream_chunk_row_cap();
    run_fragment_merge_nway(cursors, k, out_tx, order).await;
}

impl ClusterCoordinator {
    /// Uncapped streaming range-read entry point.
    ///
    /// This is used by full-table CQL scans whose result must be complete
    /// (`ALLOW FILTERING`, `SELECT DISTINCT`, and uncapped `SELECT *`). The
    /// legacy materializing range RPC is intentionally not used here because it
    /// applies a per-replica message window and would silently return partial
    /// query results.
    pub async fn coordinate_range_read_stream_all(
        &self,
        table_id: &TableId,
        row_limit: usize,
    ) -> crate::error::Result<ClusterPartitionStream> {
        self.coordinate_range_read_stream_all_with(
            table_id,
            row_limit,
            self.default_cl,
            self.default_rf,
        )
        .await
    }

    /// Uncapped streaming range-read entry point with per-query consistency
    /// and keyspace replication factor.
    pub async fn coordinate_range_read_stream_all_with(
        &self,
        table_id: &TableId,
        row_limit: usize,
        cl: crate::consistency::ConsistencyLevel,
        replication_factor: impl Into<RangeReadStrategy>,
    ) -> crate::error::Result<ClusterPartitionStream> {
        self.coordinate_range_read_stream_all_with_projection(
            table_id,
            row_limit,
            cl,
            replication_factor,
            None,
        )
        .await
    }

    pub async fn coordinate_range_read_projected_stream_all_with(
        &self,
        table_id: &TableId,
        wanted: Vec<u16>,
        cl: crate::consistency::ConsistencyLevel,
        replication_factor: impl Into<RangeReadStrategy>,
    ) -> crate::error::Result<ClusterPartitionStream> {
        self.coordinate_range_read_stream_all_with_projection(
            table_id,
            0,
            cl,
            replication_factor,
            Some(wanted),
        )
        .await
    }

    /// Compute the remote replicas a range scan may read: every remote
    /// `(host_id, addr)` in ring order, plus the count [`remote_count_for_cl`]
    /// demands beyond the local read.
    fn range_read_remotes(
        &self,
        cl: crate::consistency::ConsistencyLevel,
        replication_factor: impl Into<RangeReadStrategy>,
    ) -> RangeReadReplicas {
        let RangeReadStrategy(strategy, placement) = replication_factor.into();
        let ring = placement.unwrap_or_else(|| self.ring.load_full());
        let node_ids = ring.node_ids();
        let local_host = self.peer_manager.local_host_id();
        let mut seen = std::collections::HashSet::from([local_host]);
        let mut candidates: Vec<_> = node_ids
            .iter()
            .filter_map(|&id| ring.get_node(id))
            .filter(|node| seen.insert(node.host_id))
            .map(|node| (node.host_id, node.addr.clone()))
            .collect();
        let certificate = if matches!(strategy, ReplicationStrategy::NetworkTopology { .. }) {
            let origin = ring
                .get_node(self.local_node_id)
                .or_else(|| {
                    node_ids
                        .iter()
                        .filter_map(|id| ring.get_node(*id))
                        .find(|node| node.host_id == local_host)
                })
                .map(|node| node.data_center.clone())
                .unwrap_or_default();
            let mut scopes = Vec::new();
            for token in node_ids.iter().flat_map(|id| ring.tokens_for_node(*id)) {
                let mut hosts = std::collections::BTreeMap::new();
                let mut replicas = ring.replicas_for_strategy(token, &strategy);
                super::cl_routing::retain_eligible_replicas_for_cl(cl, &mut replicas, &ring);
                for id in replicas {
                    if let Some(node) = ring.get_node(id) {
                        hosts
                            .entry(node.host_id)
                            .or_insert_with(|| node.data_center.clone());
                    }
                }
                let scope: Vec<_> = hosts.into_iter().collect();
                if !scopes.contains(&scope) {
                    scopes.push(scope);
                }
            }
            candidates.retain(|(host, _)| {
                scopes
                    .iter()
                    .any(|scope| scope.iter().any(|(eligible, _)| eligible == host))
            });
            if matches!(
                cl,
                crate::consistency::ConsistencyLevel::LocalOne
                    | crate::consistency::ConsistencyLevel::LocalQuorum
                    | crate::consistency::ConsistencyLevel::LocalSerial
            ) {
                candidates.retain(|(host, _)| {
                    scopes.iter().any(|scope| {
                        scope
                            .iter()
                            .any(|(eligible, dc)| eligible == host && dc == &origin)
                    })
                });
            }
            Some(RangeCertificate {
                strategy: strategy.clone(),
                cl,
                origin,
                local_host,
                scopes,
            })
        } else {
            None
        };
        let unknown_local_scope = certificate.is_none()
            && matches!(
                cl,
                crate::consistency::ConsistencyLevel::LocalOne
                    | crate::consistency::ConsistencyLevel::LocalQuorum
            )
            && node_ids
                .iter()
                .filter_map(|id| ring.get_node(*id))
                .map(|node| node.data_center.as_str())
                .collect::<std::collections::HashSet<_>>()
                .len()
                > 1;
        let needed = if let Some(cert) = &certificate {
            if cert.satisfied(&std::collections::HashSet::from([local_host])) {
                0
            } else {
                2
            }
        } else if unknown_local_scope {
            candidates.len() + 1
        } else {
            remote_count_for_cl(
                cl,
                strategy.replication_factor(),
                node_ids.len().min(candidates.len() + 1),
                candidates.len(),
            )
        };
        RangeReadReplicas {
            candidates,
            needed,
            certificate,
        }
    }

    /// Drive the local resume-bounded fragmented stream + the CL-selected
    /// remote replica fragment streams (each resume-bounded at its producer)
    /// through the token-aware N-way merge, returning the merged partition
    /// stream. Shared by the paged (`*_stream_from`) variants. `resume` is the
    /// page resume position (`None` on the first page).
    async fn paged_multi_replica_stream(
        &self,
        table_id: &TableId,
        wanted: Option<Vec<u16>>,
        resume: Option<&ScanResume>,
        replicas: &RangeReadReplicas,
    ) -> crate::error::Result<ClusterPartitionStream> {
        let fanout = self
            .fan_out_remote_fragment_streams(
                table_id,
                replicas,
                wanted.as_deref(),
                resume,
                STREAM_WINDOW_CHUNKS,
            )
            .await?;
        if fanout.streams.is_empty() {
            return Err(ClusterError::Internal(format!(
                "paged streaming range read: every replica fire failed ({} of {}): {}",
                fanout.fire_failures,
                replicas.candidates.len(),
                fanout.last_error.as_deref().unwrap_or("no replica tried")
            )));
        }
        // A partial fan-out is NOT a degraded-but-usable answer: the merge below
        // would run with fewer sources than the consistency level the caller
        // asked for, and the rows it returns are indistinguishable from a real
        // quorum read. That is a silent read below the requested CL, so it is
        // refused rather than warned about.
        //
        // Reachable deterministically (not just under load): RF=5 with QUORUM
        // needs 3 sources (2 remotes + the local read); if only one remote is
        // reachable the merge would still have produced a full page from the
        // local replica plus that one remote. See
        // `quorum_scan_refuses_instead_of_serving_a_partial_fanout`.
        //
        // The error is the same shape as the total-failure case below so callers
        // see one contract: `every replica fire failed` reports how many were
        // tried when none worked, this reports the shortfall when some did.
        if replicas.certificate.is_none() && fanout.streams.len() < replicas.needed {
            tracing::warn!(
                failed = fanout.fire_failures,
                succeeded = fanout.streams.len(),
                needed = replicas.needed,
                "paged streaming range read: partial fan-out — refusing to serve below \
                 the requested consistency level"
            );
            return Err(ClusterError::Internal(format!(
                "paged streaming range read: partial fan-out — reached {} of {} \
                 required replicas ({:?} fired, {} live); refusing to serve a read \
                 below the requested consistency level{}",
                fanout.streams.len(),
                replicas.needed,
                fanout.fire_failures,
                fanout.streams.len(),
                fanout
                    .last_error
                    .as_deref()
                    .map(|e| format!(": {e}"))
                    .unwrap_or_default()
            )));
        }

        let (out_tx, out_rx) = mpsc::channel(STREAM_RECEIVER_BUFFER);
        let storage = self.storage.clone();
        let table_id = table_id.clone();
        let resume = resume.cloned();
        TaskPool::current("range-read-merge-nway-paged").spawn(async move {
            merge_local_and_remotes_fragmented(
                storage,
                table_id,
                wanted,
                resume,
                fanout.streams,
                out_tx,
            )
            .await;
        });
        let stream = futures::stream::unfold(out_rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        Ok(Box::pin(stream))
    }

    /// Resume-capable streaming range scan.
    ///
    /// Backs `WritePath::range_read_stream_all_from` (the coordinator-side
    /// paging cursor). The local-only fan-out shape (CL=ONE with the keyspace RF
    /// spanning the ring) streams the local fragmented iterator directly; a
    /// multi-replica shape fans out a resume-bounded fragment stream to each
    /// CL-selected replica and merges them with the local stream through the
    /// token-aware N-way fragment merge (`run_fragment_merge_nway`). The
    /// resume position is shipped to every replica so a resumed page never
    /// re-streams the already-emitted prefix (including mid-wide-partition);
    /// the CQL paging collector applies the exact skip-≤-last semantics on
    /// top, so the merged page is gap- and duplicate-free.
    pub async fn coordinate_range_read_stream_from(
        &self,
        table_id: &TableId,
        resume: Option<&ScanResume>,
        cl: crate::consistency::ConsistencyLevel,
        replication_factor: impl Into<RangeReadStrategy>,
    ) -> crate::error::Result<ClusterPartitionStream> {
        let replicas = self.range_read_remotes(cl, replication_factor);

        if replicas.needed == 0 {
            let stream: ClusterPartitionStream = Box::pin(
                self.storage
                    .range_iter_fragmented(table_id, resume.map(|r| &r.key), None)
                    .map(|item| {
                        item.map_err(ClusterError::Storage)
                            .map(Arc::unwrap_or_clone)
                    }),
            );
            return Ok(crate::write_path::resume_filtered_stream(
                stream,
                resume,
                self.clustering_order(table_id)?,
            ));
        }

        self.paged_multi_replica_stream(table_id, None, resume, &replicas)
            .await
    }

    /// Projection-aware resume-capable streaming range scan. See
    /// [`Self::coordinate_range_read_stream_from`]; serves the multi-replica
    /// shape via the same resume-bounded N-way fragment merge, byte-skipping
    /// unprojected cells at every replica.
    pub async fn coordinate_range_read_projected_stream_from(
        &self,
        table_id: &TableId,
        wanted: Vec<u16>,
        resume: Option<&ScanResume>,
        cl: crate::consistency::ConsistencyLevel,
        replication_factor: impl Into<RangeReadStrategy>,
    ) -> crate::error::Result<ClusterPartitionStream> {
        let replicas = self.range_read_remotes(cl, replication_factor);

        if replicas.needed == 0 {
            let stream: ClusterPartitionStream = Box::pin(
                self.storage
                    .range_iter_projected_fragmented(table_id, wanted, resume.map(|r| &r.key), None)
                    .map(|item| {
                        item.map_err(ClusterError::Storage)
                            .map(Arc::unwrap_or_clone)
                    }),
            );
            return Ok(crate::write_path::resume_filtered_stream(
                stream,
                resume,
                self.clustering_order(table_id)?,
            ));
        }

        self.paged_multi_replica_stream(table_id, Some(wanted), resume, &replicas)
            .await
    }

    /// Stream a global secondary-index lookup through the same bounded Bulk
    /// protocol as range reads, in row order, strictly after `after` when
    /// given (the last row the previous page delivered).
    ///
    /// Each node walks its local memtable/sidecar postings in row order from
    /// the cursor; the coordinator merges the node streams in row order and
    /// drops a row more than one replica returned by comparing it with the
    /// previous row. Memory is one head per node — no node, RPC hop or merge
    /// holds the hit set or a set of rows seen (t_50c8bc7d).
    pub async fn coordinate_index_read_stream(
        &self,
        table_id: &TableId,
        index_name: &str,
        index_key: &ferrosa_index::IndexKey,
        after: Option<&ferrosa_index::RowPosition>,
    ) -> crate::error::Result<ClusterPartitionStream> {
        let ring = self.ring.load();
        let remotes: Vec<(uuid::Uuid, String)> = ring
            .node_ids()
            .iter()
            .filter(|&&id| id != self.local_node_id)
            .filter_map(|&id| {
                ring.get_node(id)
                    .map(|node| (node.host_id, node.addr.clone()))
            })
            .collect();
        drop(ring);

        // The node streams arrive in the table's posting order (typed
        // clustering, t_81752c74); the merge must compare in that same order.
        let order = self
            .storage
            .clustering_order(table_id)
            .map(|clustering| ferrosa_storage::index::PostingOrder::new(&clustering))
            .ok_or_else(|| {
                ClusterError::Internal(format!(
                    "streaming index read: table {table_id} is not served by this node's \
                     storage, so its posting order is unknown"
                ))
            })?;
        let resume = after.map(|cursor| ScanResume {
            key: ferrosa_common::key::DecoratedKey::new(ferrosa_common::key::PartitionKey::new(
                cursor.partition_key.clone(),
            )),
            clustering: Some(cursor.clustering_key.clone()),
        });
        let mut sources: Vec<ClusterPartitionStream> = Vec::with_capacity(remotes.len() + 1);
        sources.push(bounded_local_index_source(
            Box::pin(
                self.storage
                    .read_by_index_stream_after(table_id, index_name, index_key, after.cloned())
                    .map(|item| item.map_err(ClusterError::Storage)),
            ),
            merge_source_fragment_timeout(),
        ));

        let index_key_bytes = index_key.0.as_slice();
        for (host_id, _addr) in remotes {
            match self
                .spawn_replica_fragment_stream(
                    table_id,
                    host_id,
                    None,
                    Some((index_name, index_key_bytes)),
                    resume.as_ref(),
                    // A posting list is not bounded by anything the caller
                    // said. `idx_entity_by_tenant` on the live cluster holds
                    // ~103,000 rows under one key — about 1,600 chunks at
                    // STREAMING_CHUNK_PARTITIONS — against a
                    // STREAM_RECEIVER_BUFFER-slot route.
                    //
                    // This used to pass 0 (unbounded), reasoning that an index
                    // walk continues by cursor rather than by window resume.
                    // That holds only while the posting list fits the route.
                    // Past it the producer fire-hoses, StreamRouter fail-loud
                    // closes the route, and the read surfaces as a retryable
                    // ReadTimeout the driver retries forever — 0.34s to fail,
                    // reported to the user as an empty memory (t_bf9b4adf).
                    //
                    // The cursor still drives paging BETWEEN pages; the window
                    // bounds one page's frames in flight. They are different
                    // axes, and the walk needs both.
                    STREAM_WINDOW_CHUNKS,
                )
                .await
            {
                Ok(stream) => sources.push(stream),
                Err(error) => {
                    return Err(ClusterError::Internal(format!(
                        "streaming index read: failed to fire request to {host_id}: {error}"
                    )))
                }
            }
        }

        Ok(merge_index_streams_in_row_order(sources, order))
    }

    async fn coordinate_range_read_stream_all_with_projection(
        &self,
        table_id: &TableId,
        row_limit: usize,
        cl: crate::consistency::ConsistencyLevel,
        replication_factor: impl Into<RangeReadStrategy>,
        projected_regular_ordinals: Option<Vec<u16>>,
    ) -> crate::error::Result<ClusterPartitionStream> {
        let replicas = self.range_read_remotes(cl, replication_factor);
        let expected_done = replicas.needed;

        // Multiple remote replicas: token-aware N-way streaming merge of the
        // local fragmented stream + one fragment stream per remote replica.
        // Bounded memory (`O(num_sources + k)`), no materialization.
        //
        // `row_limit == 0` (full scan) forwards the merged fragments directly.
        // `row_limit > 0` (a `LIMIT N` query with partition-key equality
        // predicates, targeting bounded specific partitions) streams a
        // per-partition row cap over the merged output via
        // `apply_per_partition_row_limit` — byte-identical to capping the whole
        // merged partition, but without buffering it.
        if expected_done > 1 {
            let fanout = self
                .fan_out_remote_fragment_streams(
                    table_id,
                    &replicas,
                    projected_regular_ordinals.as_deref(),
                    None,
                    STREAM_WINDOW_CHUNKS,
                )
                .await?;
            if fanout.streams.is_empty() {
                return Err(ClusterError::Internal(format!(
                    "streaming range read: every replica fire failed ({} of {}): {}",
                    fanout.fire_failures,
                    replicas.candidates.len(),
                    fanout.last_error.as_deref().unwrap_or("no replica tried")
                )));
            }
            // Refused, not warned about, for the same reason as the paged path
            // (`paged_multi_replica_stream`): merging fewer sources than the CL
            // needs is a silent read below the requested consistency level.
            if replicas.certificate.is_none() && fanout.streams.len() < expected_done {
                tracing::warn!(
                    failed = fanout.fire_failures,
                    succeeded = fanout.streams.len(),
                    needed = expected_done,
                    "streaming range read: partial fan-out — refusing to serve below \
                     the requested consistency level"
                );
                return Err(ClusterError::Internal(format!(
                    "streaming range read: partial fan-out — reached {} of {} required \
                     replicas ({} failed); refusing to serve a read below the requested \
                     consistency level{}",
                    fanout.streams.len(),
                    expected_done,
                    fanout.fire_failures,
                    fanout
                        .last_error
                        .as_deref()
                        .map(|e| format!(": {e}"))
                        .unwrap_or_default()
                )));
            }

            // N-way merge -> merge_rx.
            let (merge_tx, merge_rx) = mpsc::channel(STREAM_RECEIVER_BUFFER);
            let storage = self.storage.clone();
            let merge_table_id = table_id.clone();
            TaskPool::current("range-read-merge-nway").spawn(async move {
                merge_local_and_remotes_fragmented(
                    storage,
                    merge_table_id,
                    projected_regular_ordinals,
                    None,
                    fanout.streams,
                    merge_tx,
                )
                .await;
            });

            // Apply the per-partition row cap as a streaming stage when capped.
            let out_rx = if row_limit > 0 {
                let (cap_tx, cap_rx) = mpsc::channel(STREAM_RECEIVER_BUFFER);
                TaskPool::current("range-read-merge-nway-cap").spawn(async move {
                    apply_per_partition_row_limit(merge_rx, row_limit, cap_tx).await;
                });
                cap_rx
            } else {
                merge_rx
            };
            let stream = futures::stream::unfold(out_rx, |mut rx| async move {
                rx.recv().await.map(|item| (item, rx))
            });
            return Ok(Box::pin(stream));
        }

        if expected_done == 0 {
            // Local-only fan-out (CL=ONE / RF==cluster): no cross-replica
            // merge is needed.
            //
            // When `row_limit == 0` (the true full `SELECT *` / unbounded
            // scan — the dominant OOM path) use the FRAGMENTED iterators: a
            // single wide partition streams as bounded `<= K`-row fragments
            // rather than one giant `Vec<Row>`. The CQL row bridge flattens
            // each fragment's rows independently, so the result is
            // byte-identical to the whole-partition path.
            //
            // When `row_limit > 0` (a `LIMIT N` query with partition-key
            // equality predicates — see `safe_partition_key_filter_row_limit`)
            // the per-partition row cap must be applied to the WHOLE
            // partition, not each fragment, so we keep the whole-partition
            // iterator. Such queries target specific partition keys with a
            // small N, so the partition is already bounded — no OOM risk.
            let stream: ClusterPartitionStream = match (projected_regular_ordinals, row_limit) {
                (Some(wanted), 0) => Box::pin(
                    self.storage
                        .range_iter_projected_fragmented(table_id, wanted, None, None)
                        .map(|item| {
                            item.map_err(ClusterError::Storage)
                                .map(Arc::unwrap_or_clone)
                        }),
                ),
                (None, 0) => Box::pin(
                    self.storage
                        .range_iter_fragmented(table_id, None, None)
                        .map(|item| {
                            item.map_err(ClusterError::Storage)
                                .map(Arc::unwrap_or_clone)
                        }),
                ),
                (Some(wanted), _) => Box::pin(
                    self.storage
                        .range_iter_projected(table_id, wanted, None, None, None)
                        .map(move |item| {
                            let partition = item
                                .map_err(ClusterError::Storage)
                                .map(Arc::unwrap_or_clone)?;
                            Ok(apply_row_limit(partition, row_limit))
                        }),
                ),
                (None, _) => Box::pin(self.storage.range_iter(table_id, None, None).map(
                    move |item| {
                        let partition = item
                            .map_err(ClusterError::Storage)
                            .map(Arc::unwrap_or_clone)?;
                        Ok(apply_row_limit(partition, row_limit))
                    },
                )),
            };
            return Ok(stream);
        }

        // Windowed continuation applies to the unbounded fragment-merged shape
        // (`row_limit == 0`). The `row_limit > 0` shape targets bounded
        // specific partitions (LIMIT with partition-key equality), whose
        // result fits well inside one window — keep it unwindowed so the
        // whole-partition merge sees the legacy single-request fragmenting.
        let window_chunks = if row_limit == 0 {
            STREAM_WINDOW_CHUNKS
        } else {
            0
        };
        debug_assert_eq!(expected_done, 1);
        let fanout = self
            .fan_out_remote_fragment_streams(
                table_id,
                &replicas,
                projected_regular_ordinals.as_deref(),
                None,
                window_chunks,
            )
            .await?;
        let Some(remote_stream) = fanout.streams.into_iter().next() else {
            return Err(ClusterError::Internal(format!(
                "streaming range read: every replica fire failed ({} of {}): {}",
                fanout.fire_failures,
                replicas.candidates.len(),
                fanout.last_error.as_deref().unwrap_or("no replica tried")
            )));
        };

        let (out_tx, out_rx) = mpsc::channel(STREAM_RECEIVER_BUFFER);
        let storage = self.storage.clone();
        let table_id = table_id.clone();
        TaskPool::current("range-read-merge").spawn(async move {
            merge_local_and_single_remote_stream(
                storage,
                table_id,
                row_limit,
                projected_regular_ordinals,
                remote_stream,
                out_tx,
            )
            .await;
        });

        let stream = futures::stream::unfold(out_rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        Ok(Box::pin(stream))
    }

    /// ADR-020 streaming range-read entry point.
    ///
    /// Registers a per-call route on the shared `StreamRouter`,
    /// fires a `RangeReadStreamRequest` to every remote replica,
    /// reads the local replica directly, and consumes the streamed
    /// chunks under the idle-timeout watchdog. Always unregisters
    /// the route on exit (success or error) so the routing table
    /// does not leak.
    ///
    /// `limit` and `row_limit` are passed through to the local read
    /// for parity with the legacy method but are not enforced on
    /// remote replicas in Phase 1 — the remote handler reads via
    /// the existing storage path which already caps at 10K
    /// partitions per replica. Phase 2's lazy storage iterator
    /// removes the cap and adds an explicit max-partitions hint to
    /// the request payload.
    pub async fn coordinate_range_read_stream_limited_rows(
        &self,
        table_id: &TableId,
        limit: usize,
        row_limit: usize,
    ) -> crate::error::Result<Vec<Partition>> {
        // `limit` is the caller's own bound (a user `LIMIT N`) — NOT a
        // server-side result cap. Do not re-clamp it to 10_000: a user
        // `LIMIT 20000` must return up to 20000 rows. Memory is bounded by the
        // caller's chosen `limit`. Floor at 1 (a 0-limit bounded read is
        // meaningless).
        let limit = limit.max(1);

        // BOUNDED-STREAMING CONSUME PATH (`t_ee98faa0` / `t_3fc6be3c`).
        //
        // The former shape accumulated EVERY partition from EVERY replica into a
        // `Vec` (the legacy Vec-accumulating consumer's `StreamConsumeOutcome`
        // partitions), then extended a local-read Vec with them and deduped by
        // token — peak `O(result)`, which OOM-killed the coordinator at the
        // intentional node RAM cap.
        //
        // Route through the already-bounded, token-deduped, `<= k`-row-fragment
        // N-way merge stream (`coordinate_range_read_stream_all_with_projection`,
        // the same path the uncapped `SELECT *` uses) and collect AT MOST `limit`
        // whole partitions. Fragments of one partition key arrive consecutively,
        // so we fold them into the current partition and only start a new one on
        // a key change. Peak resident set is `O(k + partitions in flight)` from
        // the bounded merge, plus the caller's OWN `limit` result — never the
        // whole table. `row_limit` (per-partition row cap for PK-equality
        // `LIMIT N` shapes) is applied by the stream itself.
        let mut stream = self
            .coordinate_range_read_stream_all_with_projection(
                table_id,
                row_limit,
                self.default_cl,
                self.default_rf,
                None,
            )
            .await?;

        let mut out: Vec<Partition> = Vec::new();
        while let Some(item) = stream.next().await {
            let fragment = item?;
            match out.last_mut() {
                // Same partition key as the previous fragment: fold its rows in
                // (the header rode the first fragment; later fragments carry
                // `LIVE`/`None`). Folding is always allowed — even at
                // `out.len() == limit` — so the last (limit-th) partition is
                // never truncated mid-partition when its fragments span the
                // `limit` boundary. This reconstructs the whole partition without
                // ever buffering more than the bounded merge already holds.
                Some(last) if last.key == fragment.key => {
                    last.rows.extend(fragment.rows);
                }
                // New partition key. If we already hold `limit` WHOLE
                // partitions, the previous one is complete (a key change proves
                // it), so stop before starting the (limit+1)-th.
                _ => {
                    if out.len() >= limit {
                        break;
                    }
                    out.push(fragment);
                }
            }
        }

        // We stopped at `limit` distinct partitions (or end-of-stream); the
        // merge stream is deduped by token already, so no post-dedup is needed.
        // Dropping `stream` here closes the bounded receiver, which cancels /
        // back-pressures the still-running producers.
        Ok(out)
    }
}

/// Row identity of one index hit: its partition key and first row's
/// clustering (empty for a partition without clustering rows).
fn index_hit_position(partition: &Partition) -> (&[u8], &[u8]) {
    let clustering = partition
        .rows
        .first()
        .map(|row| row.clustering.as_slice())
        .unwrap_or_default();
    (partition.key.key.as_bytes(), clustering)
}

/// [`index_hit_position`] as a posting, for comparing in a [`PostingOrder`].
///
/// [`PostingOrder`]: ferrosa_storage::index::PostingOrder
fn index_hit_posting(partition: &Partition) -> ferrosa_storage::index::sidecar::RowPositionRef<'_> {
    let (partition_key, clustering_key) = index_hit_position(partition);
    ferrosa_storage::index::sidecar::RowPositionRef {
        partition_key,
        clustering_key,
    }
}

/// Merge per-node index streams — each in row order — into one stream in row
/// order, yielding each row once.
///
/// A row that several replicas return (RF > 1) surfaces from each of them
/// consecutively and every copy after the first is dropped by comparison with
/// the previous row, so no set of rows seen is kept: memory is one head per
/// node plus the previous row's key. A node's error ends the merged stream
/// with that error — its undelivered rows are never passed off as absent.
/// Bound each row pull from the LOCAL engine index walk by the merge-source
/// budget ([`merge_source_fragment_timeout`], 30 s).
///
/// `merge_index_streams_in_row_order` awaits its sources in order. Remote
/// sources carry the idle watchdog and the no-data deadline; the local walk
/// carried nothing, so a walk blocked behind its own node's tables lock parked
/// the merge and every remote route behind it. A source that produces no row
/// within the budget now yields one loud error and ends.
///
/// Only the local source is wrapped: a remote whose walk is slow but
/// progressing (an R2 rehydrate) keeps its stream open through progress-gated
/// heartbeats, and a per-row bound on it would undo that.
pub(crate) fn bounded_local_index_source(
    source: ClusterPartitionStream,
    budget: Duration,
) -> ClusterPartitionStream {
    Box::pin(futures::stream::unfold(
        Some(source),
        move |state| async move {
            let mut source = state?;
            match tokio::time::timeout(budget, source.next()).await {
                Ok(Some(item)) => Some((item, Some(source))),
                Ok(None) => None,
                // Dropping `source` here releases the walker behind it.
                Err(_elapsed) => Some((
                    Err(ClusterError::Internal(format!(
                        "streaming index read: the local index walk produced no row within \
                         {}ms; failing loudly rather than waiting forever (a silent local \
                         source must not stall the merge or the remote routes behind it)",
                        budget.as_millis()
                    ))),
                    None,
                )),
            }
        },
    ))
}

pub(crate) fn merge_index_streams_in_row_order(
    sources: Vec<ClusterPartitionStream>,
    order: ferrosa_storage::index::PostingOrder,
) -> ClusterPartitionStream {
    struct Merge {
        sources: Vec<ClusterPartitionStream>,
        heads: Vec<Option<Partition>>,
        exhausted: Vec<bool>,
        previous: Option<ferrosa_index::RowPosition>,
        failed: bool,
        /// Every node yields its hits in the table's posting order: partition
        /// key bytes, then TYPED clustering (t_81752c74).
        order: ferrosa_storage::index::PostingOrder,
    }
    let node_count = sources.len();
    let merge = Merge {
        sources,
        heads: (0..node_count).map(|_| None).collect(),
        exhausted: vec![false; node_count],
        previous: None,
        failed: false,
        order,
    };
    Box::pin(futures::stream::unfold(merge, |mut merge| async move {
        if merge.failed {
            return None;
        }
        loop {
            // Every live node must show its next row before the smallest can
            // be chosen; each fill pulls exactly one item.
            for node in 0..merge.sources.len() {
                if merge.heads[node].is_some() || merge.exhausted[node] {
                    continue;
                }
                match merge.sources[node].next().await {
                    Some(Ok(partition)) => merge.heads[node] = Some(partition),
                    Some(Err(error)) => {
                        merge.failed = true;
                        return Some((Err(error), merge));
                    }
                    None => merge.exhausted[node] = true,
                }
            }
            let order = &merge.order;
            let smallest = merge
                .heads
                .iter()
                .enumerate()
                .filter_map(|(node, head)| head.as_ref().map(|p| (index_hit_posting(p), node)))
                .min_by(|(a, a_node), (b, b_node)| {
                    order.rows(*a, *b).then_with(|| a_node.cmp(b_node))
                })
                .map(|(_, node)| node)?;
            let partition = merge.heads[smallest]
                .take()
                .expect("the smallest head was just observed");
            let position = index_hit_posting(&partition);
            let repeat = merge.previous.as_ref().is_some_and(|previous| {
                order
                    .rows(
                        ferrosa_storage::index::sidecar::RowPositionRef::from(previous),
                        position,
                    )
                    .is_eq()
            });
            if repeat {
                continue;
            }
            merge.previous = Some(position.to_owned_position());
            return Some((Ok(partition), merge));
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consistency::ConsistencyLevel as CL;
    use ferrosa_common::key::{DecoratedKey, PartitionKey};
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Partition, Row};

    /// The merge over opaque byte clustering keys (a `blob` column), which is
    /// what these tests' hits carry. Shadows the glob-imported merge.
    fn merge_index_streams_in_row_order(
        sources: Vec<ClusterPartitionStream>,
    ) -> ClusterPartitionStream {
        super::merge_index_streams_in_row_order(
            sources,
            ferrosa_storage::index::PostingOrder::opaque_bytes(),
        )
    }

    /// Node streams of a signed `int` clustering key merge in TYPED order,
    /// replica copies dropped (t_81752c74). Negative control: the same
    /// streams under raw byte order put `-1` after `1`.
    #[tokio::test]
    async fn index_streams_merge_in_typed_clustering_order() {
        let int = |v: i32| v.to_be_bytes();
        let streams = || {
            vec![
                replica(vec![index_hit(b"a", &int(-5)), index_hit(b"a", &int(1))]),
                replica(vec![
                    index_hit(b"a", &int(-5)),
                    index_hit(b"a", &int(-1)),
                    index_hit(b"a", &int(300)),
                ]),
            ]
        };
        let collect = |merged: ClusterPartitionStream| async move {
            merged
                .map(|hit| {
                    let hit = hit.expect("no error");
                    i32::from_be_bytes(hit.rows[0].clustering.as_slice().try_into().unwrap())
                })
                .collect::<Vec<_>>()
                .await
        };
        let typed = ferrosa_storage::index::PostingOrder::new(
            &ferrosa_common::ClusteringComparator::from_types(["int"]),
        );
        assert_eq!(
            collect(super::merge_index_streams_in_row_order(streams(), typed)).await,
            [-5, -1, 1, 300]
        );
        let bytes = ferrosa_storage::index::PostingOrder::new(
            &ferrosa_common::ClusteringComparator::legacy_bytewise(),
        );
        assert_ne!(
            collect(super::merge_index_streams_in_row_order(streams(), bytes)).await,
            [-5, -1, 1, 300]
        );
    }

    /// One index hit as a node streams it: a partition carrying one row.
    fn index_hit(pk: &[u8], ck: &[u8]) -> crate::error::Result<Partition> {
        Ok(Partition {
            key: DecoratedKey::new(PartitionKey::new(pk.to_vec())),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(Row {
                clustering: ck.to_vec(),
                cells: Vec::new(),
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(1),
            })],
        })
    }

    fn replica(hits: Vec<crate::error::Result<Partition>>) -> ClusterPartitionStream {
        Box::pin(futures::stream::iter(hits))
    }

    fn heartbeat_frame(request_id: u32, seq: u32) -> Message {
        let hb = RangeReadStreamHeartbeatPayload { request_id, seq };
        Message::RangeReadStreamHeartbeat(Bytes::from(bincode::serialize(&hb).unwrap()))
    }

    /// INVARIANT: heartbeats alone never keep a remote stream open past the
    /// no-data deadline. A replica built before the progress-gated heartbeat
    /// still heartbeats every 3 s while its walk is stuck; each one resets the
    /// 30 s idle watchdog, so without a deadline heartbeats cannot reset, the
    /// forwarder waited forever and the merge above it kept the coordinator's
    /// local walker parked inside `tables.read()`.
    #[tokio::test(start_paused = true)]
    async fn heartbeats_without_data_fail_the_stream_at_the_no_data_deadline() {
        const REQ: u32 = 9;
        let (frame_tx, frame_rx) = mpsc::channel::<Message>(STREAM_RECEIVER_BUFFER);
        let (out_tx, mut out_rx) = mpsc::channel(STREAM_RECEIVER_BUFFER);
        let forwarder = tokio::spawn(forward_remote_range_stream(frame_rx, REQ, 1, out_tx));
        let heartbeats = tokio::spawn(async move {
            let mut seq = 0u32;
            loop {
                tokio::time::sleep(Duration::from_secs(3)).await;
                if frame_tx.send(heartbeat_frame(REQ, seq)).await.is_err() {
                    return;
                }
                seq += 1;
            }
        });

        let deadline = stream_no_data_deadline();
        let first = tokio::time::timeout(deadline + Duration::from_secs(10), out_rx.recv())
            .await
            .expect("heartbeats alone kept the stream open past the no-data deadline");
        heartbeats.abort();
        let err = first
            .expect("the forwarder must deliver its failure")
            .expect_err("a heartbeat-only stream must fail");
        assert!(
            matches!(
                err.kind(),
                crate::error::ClusterErrorKind::ReadTimeout { .. }
            ),
            "a no-data stall is a retryable read timeout, got {err:?}"
        );
        assert!(matches!(forwarder.await.unwrap(), ForwardOutcome::Failed));
    }

    /// Regression for the node2 wedge (2026-10-03), end to end on one node:
    /// the REAL engine index walker as the local source, the REAL forwarder as
    /// a remote that sends only heartbeats (a replica whose walk is stuck,
    /// built before heartbeats were progress-gated). The merge waits on that
    /// remote while the local walker sits parked in `blocking_send` inside
    /// `tables.read()`; DDL (`tables.write()`) then blocks, and every later
    /// reader behind it. The stream must fail within the no-data deadline so
    /// the merge drops and the walker's guard is released.
    ///
    /// Paused time, driven with `advance`: the walker runs on a real blocking
    /// thread, which inhibits the paused clock's auto-advance.
    #[tokio::test(start_paused = true)]
    async fn a_heartbeat_only_remote_releases_the_local_index_walker() {
        use ferrosa_common::cell::CellValue;
        use ferrosa_common::schema::{ColumnDefinition, TableSchema};
        use ferrosa_storage::{StorageEngine, StorageEngineConfig};

        const INDEX: &str = "hb_val_idx";
        fn schema(table: &str) -> TableSchema {
            TableSchema {
                keyspace: "hb_ks".to_string(),
                table: table.to_string(),
                key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
                clustering_columns: vec![ColumnDefinition {
                    name: "ck".to_string(),
                    type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
                }],
                static_columns: vec![],
                regular_columns: vec![ColumnDefinition {
                    name: "val".to_string(),
                    type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
                }],
                extensions: Default::default(),
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(
            StorageEngine::new(StorageEngineConfig::test_config(dir.path()), None).unwrap(),
        );
        engine
            .register_table_with_indexes(schema("hits"), vec![(INDEX.to_string(), 0_usize)])
            .unwrap();
        let tid = TableId::new("hb_ks", "hits");
        for n in 0..32_i32 {
            let key = DecoratedKey::new(PartitionKey::new(format!("pk{n}").into_bytes()));
            let row = Row {
                clustering: n.to_be_bytes().to_vec(),
                cells: vec![(0, CellValue::live(b"hot".to_vec(), 1))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(1),
            };
            engine.write(&tid, &key, Arc::new(row), 1).unwrap();
        }

        let local: ClusterPartitionStream = Box::pin(
            engine
                .read_by_index_stream(&tid, INDEX, &ferrosa_index::IndexKey(b"hot".to_vec()))
                .map(|item| item.map_err(ClusterError::Storage)),
        );
        const REQ: u32 = 7;
        let (frame_tx, frame_rx) = mpsc::channel::<Message>(STREAM_RECEIVER_BUFFER);
        let (remote_tx, remote_rx) = mpsc::channel(STREAM_RECEIVER_BUFFER);
        tokio::spawn(forward_remote_range_stream(frame_rx, REQ, 1, remote_tx));
        let remote: ClusterPartitionStream = Box::pin(clean_end_guarded_stream(
            remote_rx,
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            uuid::Uuid::from_u128(2),
        ));
        let heartbeats = tokio::spawn(async move {
            let mut seq = 0u32;
            loop {
                tokio::time::sleep(Duration::from_secs(3)).await;
                if frame_tx.send(heartbeat_frame(REQ, seq)).await.is_err() {
                    return;
                }
                seq += 1;
            }
        });

        let mut merged = merge_index_streams_in_row_order(vec![local, remote]);
        let consumer = tokio::spawn(async move {
            // As the CQL page collector does: an error ends the read and
            // drops the merge, and with it the local walker.
            let first = merged.next().await;
            drop(merged);
            first.map(|r| r.is_err())
        });

        // Let the walker fill its channel and park, then run the clock past
        // the no-data deadline one heartbeat at a time.
        std::thread::sleep(Duration::from_millis(100));
        let horizon = stream_no_data_deadline() + Duration::from_secs(30);
        let mut elapsed = Duration::ZERO;
        while elapsed < horizon && !consumer.is_finished() {
            tokio::time::advance(Duration::from_secs(1)).await;
            for _ in 0..4 {
                tokio::task::yield_now().await;
            }
            elapsed += Duration::from_secs(1);
        }
        heartbeats.abort();
        let finished = consumer.is_finished();
        if !finished {
            // Drop the merge so the parked walker unparks and the runtime can
            // shut down after the assertion fails, instead of hanging on it.
            consumer.abort();
        }
        assert!(
            finished,
            "the merge was still waiting on a heartbeat-only remote after {}s",
            horizon.as_secs()
        );
        assert_eq!(
            consumer.await.unwrap(),
            Some(true),
            "the heartbeat-only remote must surface as an error"
        );

        let ddl_engine = Arc::clone(&engine);
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            ddl_engine
                .register_table(schema("created_during_read"))
                .unwrap();
            let _ = done_tx.send(());
        });
        assert!(
            done_rx.recv_timeout(Duration::from_secs(5)).is_ok(),
            "DDL still blocked: the local index walker kept tables.read() after the merge failed"
        );
    }

    /// INVARIANT: a silent LOCAL index source cannot wedge the index merge.
    /// The merge awaits sources in order and the local engine walk has no idle
    /// watchdog of its own (remotes have the watchdog and the no-data
    /// deadline), so a walk blocked on its own node's tables lock parked the
    /// merge -- and every remote route behind it -- forever. The same hazard
    /// 1cfedfb2 closed for `FragmentCursor`.
    #[tokio::test(start_paused = true)]
    async fn a_silent_local_index_source_fails_the_merge_loudly() {
        let silent_local: ClusterPartitionStream = bounded_local_index_source(
            Box::pin(futures::stream::pending()),
            DEFAULT_MERGE_SOURCE_FRAGMENT_TIMEOUT,
        );
        let ready_remote = replica(vec![index_hit(b"a", b"1"), index_hit(b"b", b"1")]);
        let mut merged = merge_index_streams_in_row_order(vec![silent_local, ready_remote]);

        let first = tokio::time::timeout(
            DEFAULT_MERGE_SOURCE_FRAGMENT_TIMEOUT + Duration::from_secs(5),
            merged.next(),
        )
        .await
        .expect("a silent local source wedged the index merge");
        let err = first
            .expect("the merge must report the stall")
            .expect_err("a silent local source must be an error, not a short result");
        assert!(
            err.to_string().contains("produced no row"),
            "the error must name the condition: {err}"
        );
    }

    /// Control: a slow but live local source is not killed by the bound.
    #[tokio::test(start_paused = true)]
    async fn a_slow_local_index_source_is_not_killed() {
        let slow = futures::stream::unfold(0u8, |n| async move {
            if n == 3 {
                return None;
            }
            tokio::time::sleep(DEFAULT_MERGE_SOURCE_FRAGMENT_TIMEOUT / 2).await;
            Some((index_hit(&[b'a' + n], b"1"), n + 1))
        });
        // Explicit budget: the process-wide test override is shared with
        // concurrently running tests.
        let local =
            bounded_local_index_source(Box::pin(slow), DEFAULT_MERGE_SOURCE_FRAGMENT_TIMEOUT);
        let mut merged = merge_index_streams_in_row_order(vec![local, replica(vec![])]);
        let mut rows = 0;
        while let Some(item) = merged.next().await {
            item.expect("a slow but live source must not be errored");
            rows += 1;
        }
        assert_eq!(rows, 3);
    }

    /// Control: a stream that delivers data keeps going past the no-data
    /// deadline. The deadline measures time since the last DATA frame, not
    /// since the stream began.
    #[tokio::test(start_paused = true)]
    async fn a_stream_delivering_data_outlives_the_no_data_deadline() {
        const REQ: u32 = 10;
        let (frame_tx, frame_rx) = mpsc::channel::<Message>(STREAM_RECEIVER_BUFFER);
        let (out_tx, mut out_rx) = mpsc::channel(STREAM_RECEIVER_BUFFER);
        let forwarder = tokio::spawn(forward_remote_range_stream(frame_rx, REQ, 1, out_tx));
        let deadline = stream_no_data_deadline();
        let steps = (deadline.as_secs() / 10) * 3;
        let feeder = tokio::spawn(async move {
            for seq in 0..steps as u32 {
                tokio::time::sleep(Duration::from_secs(10)).await;
                let chunk = crate::raft::handlers::RangeReadStreamChunkPayload {
                    request_id: REQ,
                    seq,
                    partitions: vec![crate::raft::handlers::partition_to_wire(partition(
                        &seq.to_be_bytes(),
                    ))],
                };
                let bytes = Bytes::from(bincode::serialize(&chunk).unwrap());
                if frame_tx
                    .send(Message::RangeReadStreamChunk(bytes))
                    .await
                    .is_err()
                {
                    return None;
                }
            }
            Some(frame_tx)
        });
        let mut received = 0u64;
        while received < steps {
            let item = out_rx.recv().await.expect("stream ended early");
            item.expect("a stream delivering data must not be failed");
            received += 1;
        }
        drop(feeder.await.unwrap());
        forwarder.abort();
    }

    /// One partition holding a single row, keyed by `pk`.
    fn partition(pk: &[u8]) -> Partition {
        Partition {
            key: DecoratedKey::new(PartitionKey::new(pk.to_vec())),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(Row {
                clustering: Vec::new(),
                cells: Vec::new(),
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(1),
            })],
        }
    }

    /// A source that yields one fragment and then goes SILENT forever.
    ///
    /// This models the real shape: a remote replica's producer emits its
    /// flow-control window and then parks waiting for its consumer (or is
    /// mid-storage-read). The stream neither yields nor closes -- exactly the
    /// state `FragmentCursor::ensure_peeked` parks in.
    fn silent_after_first(pk: &[u8]) -> BoxedFragmentStream {
        let first = partition(pk);
        Box::pin(
            futures::stream::once(async move { Ok(first) })
                .chain(futures::stream::pending::<Result<Partition, ClusterError>>()),
        )
    }

    /// A source that yields every fragment immediately and cleanly ends.
    fn complete(pks: &[&[u8]]) -> BoxedFragmentStream {
        let items: Vec<Result<Partition, ClusterError>> =
            pks.iter().map(|pk| Ok(partition(pk))).collect();
        Box::pin(futures::stream::iter(items))
    }

    /// INVARIANT: a source that is merely SLOW is not killed.
    ///
    /// The bound added to `ensure_peeked` must not convert a legitimately slow
    /// source into a failure. Two fragments 50ms apart, under a 2s budget, must
    /// both be delivered: the guard is an inactivity detector, not a rate limiter.
    #[tokio::test]
    async fn a_slow_but_live_source_is_not_killed() {
        set_merge_source_fragment_timeout_for_test(Duration::from_secs(2));
        let slow = Box::pin(
            futures::stream::once(async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                Ok(partition(b"a"))
            })
            .chain(futures::stream::once(async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                Ok(partition(b"b"))
            })),
        );

        let (out_tx, mut out_rx) = mpsc::channel(STREAM_RECEIVER_BUFFER);
        let cursors = vec![FragmentCursor::new(slow).boxed()];
        let merge = tokio::spawn(async move {
            run_fragment_merge_nway(
                cursors,
                4096,
                out_tx,
                ferrosa_common::ClusteringComparator::from_types(["blob"]),
            )
            .await;
        });

        let mut keys = Vec::new();
        while let Some(item) = out_rx.recv().await {
            keys.push(
                item.expect("a slow source must not be errored")
                    .key
                    .key
                    .as_bytes()
                    .to_vec(),
            );
        }
        merge.await.unwrap();

        assert_eq!(
            keys,
            vec![b"a".to_vec(), b"b".to_vec()],
            "a slow-but-live source must deliver every fragment; the inactivity guard must \
             not cut off a producing source"
        );
    }

    /// INVARIANT: a source that ENDS cleanly still ends the scan cleanly.
    ///
    /// The bound must not manufacture an error for a source that legitimately has
    /// no more data. This is the fail-loud rule's counterpart: loud on a wedge,
    /// silent-successful on genuine exhaustion.
    #[tokio::test]
    async fn a_completed_source_still_ends_the_scan_cleanly() {
        set_merge_source_fragment_timeout_for_test(Duration::from_millis(200));
        let (out_tx, mut out_rx) = mpsc::channel(STREAM_RECEIVER_BUFFER);
        let cursors = vec![FragmentCursor::new(complete(&[b"a", b"b"])).boxed()];
        let merge = tokio::spawn(async move {
            run_fragment_merge_nway(
                cursors,
                4096,
                out_tx,
                ferrosa_common::ClusteringComparator::from_types(["blob"]),
            )
            .await;
        });

        let mut delivered = Vec::new();
        while let Some(item) = out_rx.recv().await {
            delivered.push(item);
        }
        merge.await.unwrap();

        assert!(
            delivered.iter().all(|i| i.is_ok()),
            "a source that ends on its own must NOT produce an error; got {:?}",
            delivered.iter().filter(|i| i.is_err()).collect::<Vec<_>>()
        );
        assert_eq!(delivered.len(), 2, "both fragments must be delivered");
    }

    /// INVARIANT: one silent source must not HIDE a second live source's data.
    ///
    /// The ordering bug is not only that the merge hangs -- it is that sources
    /// behind the silent one are never polled at all. With the bound in place the
    /// live source's fragments must actually reach the consumer.
    #[tokio::test]
    async fn a_live_source_behind_a_silent_one_is_still_polled() {
        set_merge_source_fragment_timeout_for_test(Duration::from_millis(200));
        let (out_tx, mut out_rx) = mpsc::channel(STREAM_RECEIVER_BUFFER);
        let cursors = vec![
            // Silent source first, exactly as the local engine stream sits at
            // cursors[0] in `merge_local_and_remotes_fragmented`.
            FragmentCursor::new(silent_after_first(b"a")).boxed(),
            FragmentCursor::new(complete(&[b"b", b"c"])).boxed(),
        ];
        let merge = tokio::spawn(async move {
            run_fragment_merge_nway(
                cursors,
                4096,
                out_tx,
                ferrosa_common::ClusteringComparator::from_types(["blob"]),
            )
            .await;
        });

        let mut delivered = Vec::new();
        while let Some(item) = out_rx.recv().await {
            delivered.push(item);
        }
        merge.await.unwrap();

        let err = delivered
            .iter()
            .find_map(|i| i.as_ref().err())
            .expect("the silent source must be reported as an error");
        assert!(
            err.to_string().contains("produced no fragment"),
            "expected the loud silence error, got: {err}"
        );
    }

    /// THE SAME STALL ON THE OTHER MERGE PATH.
    ///
    /// `merge_local_and_single_remote_whole_streams` is the whole-partition
    /// merge used by `LIMIT N` + partition-key-equality reads. It does NOT go
    /// through `FragmentCursor`, so the per-fragment bound added to
    /// `ensure_peeked` does not cover it -- it awaits `local_stream.next()`
    /// directly, and its local stream is built straight from
    /// `storage.range_iter(...)` with no idle watchdog.
    ///
    /// So the same wedge is reachable here: a silent local read parks the merge
    /// before the remote source is ever polled, and nothing can interrupt it.
    /// Fixed by the same bounded-pull helper the fragment path uses.
    #[tokio::test]
    async fn a_silent_local_source_must_not_wedge_the_whole_merge() {
        set_merge_source_fragment_timeout_for_test(Duration::from_millis(200));
        let local: ClusterPartitionStream = Box::pin(futures::stream::pending());
        let remote: ClusterPartitionStream =
            Box::pin(futures::stream::iter(vec![Ok(partition(b"r"))]));

        let (out_tx, mut out_rx) = mpsc::channel(STREAM_RECEIVER_BUFFER);
        let merge = tokio::spawn(async move {
            merge_local_and_single_remote_whole_streams(
                local,
                remote,
                0,
                out_tx,
                ferrosa_common::ClusteringComparator::from_types(["blob"]),
            )
            .await;
        });

        let mut delivered = Vec::new();
        let drained = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = out_rx.recv().await {
                delivered.push(item);
            }
        })
        .await;

        merge.abort();

        assert!(
            drained.is_ok(),
            "the whole merge wedged on a silent LOCAL source: it delivered {} item(s) and never \
             terminated within 5s. This path bypasses `FragmentCursor`, so it needs the same \
             bounded pull the fragment merge uses.",
            delivered.len()
        );
        let err = delivered
            .iter()
            .find_map(|i| i.as_ref().err())
            .expect("the silent local source must be reported as a loud error");
        assert!(
            err.to_string().contains("produced no fragment"),
            "the error must name the condition, got: {err}"
        );
    }

    /// INVARIANT: the whole merge still streams a normal, live pair correctly.
    ///
    /// The bound must not disturb ordinary merging: one local + one remote, both
    /// live, must both come through (including a same-token merge).
    #[tokio::test]
    async fn the_whole_merge_still_merges_a_live_pair() {
        set_merge_source_fragment_timeout_for_test(Duration::from_secs(2));
        let local: ClusterPartitionStream = Box::pin(futures::stream::iter(vec![
            Ok(partition(b"a")),
            Ok(partition(b"c")),
        ]));
        let remote: ClusterPartitionStream =
            Box::pin(futures::stream::iter(vec![Ok(partition(b"b"))]));

        let (out_tx, mut out_rx) = mpsc::channel(STREAM_RECEIVER_BUFFER);
        let merge = tokio::spawn(async move {
            merge_local_and_single_remote_whole_streams(
                local,
                remote,
                0,
                out_tx,
                ferrosa_common::ClusteringComparator::from_types(["blob"]),
            )
            .await;
        });

        let mut keys = Vec::new();
        let mut tokens = Vec::new();
        while let Some(item) = out_rx.recv().await {
            let p = item.expect("a live pair must not error");
            tokens.push(p.key.token.0);
            keys.push(p.key.key.as_bytes().to_vec());
        }
        merge.await.unwrap();

        // The merged order is by TOKEN, not by key bytes: a decorated key's
        // position on the ring is its token. So the assertion is that the
        // output is token-sorted and complete -- not some assumed byte order.
        let mut sorted = tokens.clone();
        sorted.sort_unstable();
        assert_eq!(
            tokens, sorted,
            "a live local+remote pair must merge in ascending token order"
        );
        let mut got = keys.clone();
        got.sort();
        assert_eq!(
            got,
            vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()],
            "every key from both sources must be delivered exactly once"
        );
    }

    /// THE STALL: one silent source must not wedge the whole merge.
    ///
    /// `run_fragment_merge_nway_inner` picks the smallest token by walking the
    /// cursors **in order** and awaiting each one:
    ///
    /// ```text
    /// for c in cursors.iter_mut() {
    ///     let t = try_or_forward!(c.peek_token().await);   // <-- parks here
    /// ```
    ///
    /// The local engine stream is always `cursors[0]` (see
    /// `merge_local_and_remotes_fragmented`). It has NO idle watchdog -- the
    /// 30 s `IdleTimeoutWatchdog` guards only a REMOTE replica's route channel,
    /// because `spawn_replica_fragment_stream` wraps the remote in
    /// `clean_end_guarded_stream` and the local stream comes straight from
    /// `storage.range_iter_fragmented`. So the merge parks on the local stream
    /// with nothing able to interrupt it, and every other source -- including
    /// one that is complete and ready -- is never even polled. The scan hangs
    /// until the CONSUMER's timeout fires, which is what the live failure
    /// observed: "a pull stalled for 30s".
    ///
    /// A source that has genuinely gone quiet must surface as a loud, retryable
    /// error (the fail-loud rule), never as an unbounded wait: the caller cannot
    /// tell the difference between "still scanning" and "wedged".
    #[tokio::test]
    async fn a_silent_first_source_must_not_wedge_the_merge() {
        // Short budget so the test proves the mechanism in well under a second
        // instead of waiting out the 30s production default.
        set_merge_source_fragment_timeout_for_test(Duration::from_millis(200));
        let (out_tx, mut out_rx) = mpsc::channel(STREAM_RECEIVER_BUFFER);
        let cursors = vec![
            FragmentCursor::new(silent_after_first(b"a")).boxed(),
            FragmentCursor::new(complete(&[b"b", b"c"])).boxed(),
        ];

        let merge = tokio::spawn(async move {
            run_fragment_merge_nway(
                cursors,
                4096,
                out_tx,
                ferrosa_common::ClusteringComparator::from_types(["blob"]),
            )
            .await;
        });

        // Drain with a budget far below the 30 s product idle timeout: a merge
        // that needs 30 s to notice a wedged source is the bug under test.
        let mut delivered = Vec::new();
        let drained = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(item) = out_rx.recv().await {
                delivered.push(item);
            }
        })
        .await;

        merge.abort();

        assert!(
            drained.is_ok(),
            "the merge wedged on a silent source: it delivered {} fragment(s) and never \
             terminated within 5s. One unresponsive source must not stall the scan -- it must \
             surface a loud, retryable error (the product idle timeout guards only REMOTE \
             sources, not the local engine stream at cursors[0]). This is the live \
             'a pull stalled for 30s' failure.",
            delivered.len()
        );

        // And the termination must be the LOUD error, not a silent short scan:
        // the consumer has to be able to tell "a source went quiet" apart from
        // "the table ended here". A silent close here would be exactly the
        // partial-result bug this codebase fails loudly to avoid.
        let err = delivered
            .iter()
            .find_map(|item| item.as_ref().err())
            .expect(
                "the merge must report the silent source as an ERROR; ending the stream cleanly \
                 would return a silent partial result",
            );
        let msg = err.to_string();
        assert!(
            msg.contains("produced no fragment"),
            "the error must name the condition so a live failure is legible, got: {msg}"
        );
    }

    /// t_4b7d9c72 — a source starved BEFORE it was ever polled must not be
    /// reported as a source that "produced no fragment".
    ///
    /// `next_fragment_bounded` wraps `stream.next()`. For a LOCAL engine stream
    /// that future is not "pull one fragment": it is the whole admission queue
    /// plus the pull, because the producer task only starts producing once the
    /// scheduler admits it (`spawn_resumable_range_scan` -> `execute_scan`). On a
    /// loaded CI runner a scan that is legitimately queued behind a slower scan
    /// therefore burns the same budget as a scan whose walk is wedged, and the
    /// merge names it "produced no fragment within 30000ms". That is the flake:
    /// #499 and #500 red at exactly 30.24 s and 30.60 s with the test file
    /// byte-identical to main.
    ///
    /// The consumer's contract is that the error names the condition. "A source
    /// produced no fragment" is a claim about the SOURCE; a source that has not
    /// been scheduled yet has not produced nothing, it has not been asked. The
    /// two must read differently, or the detector cannot be trusted and the
    /// budget gets widened until it stops firing.
    ///
    /// RED as written: the starved source reports "produced no fragment", so the
    /// assertion on the message fails. It fails on the BEHAVIOUR of the current
    /// code, not on a symbol this change adds.
    #[tokio::test]
    async fn a_source_starved_before_it_was_polled_is_not_reported_as_wedged() {
        set_merge_source_fragment_timeout_for_test(Duration::from_millis(150));
        // A source that has produced nothing because it was never scheduled: it
        // is still waiting for an admission slot when the budget expires. The
        // scheduler's fair queue is what supplies that delay in production; a
        // `pending` head is the same observable shape to the merge, which is
        // what makes it the right fixture here.
        let starved: BoxedFragmentStream = Box::pin(futures::stream::once(async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok(partition(b"late"))
        }));
        // The producer's own record: it has never been admitted, so every
        // microsecond of the budget was queue wait.
        let admission = ferrosa_storage::store::ScanAdmission::default();
        let mut cursor = FragmentCursor::new(starved);
        cursor.admission = Some(admission);
        let (out_tx, mut out_rx) = mpsc::channel(STREAM_RECEIVER_BUFFER);
        let cursors = vec![cursor.boxed()];
        let merge = tokio::spawn(async move {
            run_fragment_merge_nway(
                cursors,
                4096,
                out_tx,
                ferrosa_common::ClusteringComparator::from_types(["blob"]),
            )
            .await;
        });

        let mut delivered = Vec::new();
        while let Some(item) = out_rx.recv().await {
            delivered.push(item);
        }
        merge.await.unwrap();

        let err = delivered
            .iter()
            .find_map(|item| item.as_ref().err())
            .expect("a source that never delivered must surface as an error, not a short scan");
        let msg = err.to_string();
        assert!(
            !msg.contains("produced no fragment"),
            "a source that was never scheduled did not 'produce no fragment' -- it was not \
             asked. Reporting queue wait as an unproductive source is what makes a loaded \
             runner indistinguishable from a wedged walk, and is why the budget gets widened \
             until the detector stops firing (t_4b7d9c72). Got: {msg}"
        );
    }

    /// t_50c8bc7d: each node streams its index hits in row order, so the
    /// coordinator can merge them in row order and drop an RF>1 replica's copy
    /// of a row by comparing it with the previous row — holding one head per
    /// node, not a set of every row seen. Row order is also what lets the next
    /// page resume after the last row delivered.
    #[tokio::test]
    async fn index_streams_merge_in_row_order_and_drop_replica_copies() {
        let merged = merge_index_streams_in_row_order(vec![
            replica(vec![index_hit(b"a", b"1"), index_hit(b"c", b"1")]),
            // A second replica of `a` and `c`, plus `b` of its own.
            replica(vec![
                index_hit(b"a", b"1"),
                index_hit(b"b", b"1"),
                index_hit(b"c", b"1"),
            ]),
            replica(vec![index_hit(b"a", b"2"), index_hit(b"d", b"")]),
        ]);
        let rows: Vec<(Vec<u8>, Vec<u8>)> = merged
            .map(|hit| {
                let hit = hit.expect("no replica failed");
                (
                    hit.key.key.as_bytes().to_vec(),
                    hit.rows[0].clustering.clone(),
                )
            })
            .collect()
            .await;
        assert_eq!(
            rows,
            vec![
                (b"a".to_vec(), b"1".to_vec()),
                (b"a".to_vec(), b"2".to_vec()),
                (b"b".to_vec(), b"1".to_vec()),
                (b"c".to_vec(), b"1".to_vec()),
                (b"d".to_vec(), Vec::new()),
            ],
            "row order across nodes, each row once"
        );
    }

    /// A node that fails mid-stream fails the merged read; the rows it did
    /// not deliver must not be passed off as absent.
    #[tokio::test]
    async fn a_failing_replica_fails_the_merged_index_stream() {
        let merged = merge_index_streams_in_row_order(vec![
            replica(vec![index_hit(b"a", b"1"), index_hit(b"c", b"1")]),
            replica(vec![
                index_hit(b"b", b"1"),
                Err(ClusterError::Internal("replica lost its index".into())),
            ]),
        ]);
        let outcome: Vec<_> = merged.collect().await;
        assert!(
            outcome.iter().any(|item| item.is_err()),
            "the failure must reach the reader: {outcome:?}"
        );
    }

    /// A readiness probe must observe every replica's initial status before
    /// accepting even its first local hit.
    #[tokio::test]
    async fn index_readiness_probe_reports_remote_staleness_before_first_local_hit() {
        let mut merged = merge_index_streams_in_row_order(vec![
            replica(vec![index_hit(b"a", b"1")]),
            replica(vec![Err(ClusterError::Internal(
                "secondary index is not current; backfill pending".into(),
            ))]),
        ]);

        let error = merged
            .next()
            .await
            .expect("remote staleness must produce an item")
            .expect_err("the first item must report the stale remote, before any local hit");
        assert!(error.to_string().contains("not current"));
    }

    /// A remote that has not answered cannot be treated as an empty source.
    #[tokio::test]
    async fn index_readiness_probe_waits_for_remote_status_before_first_local_hit() {
        let (status_tx, status_rx) = tokio::sync::oneshot::channel::<()>();
        let remote: ClusterPartitionStream = Box::pin(futures::stream::once(async move {
            status_rx
                .await
                .expect("the test must release the remote status");
            Err(ClusterError::Internal(
                "secondary index is not current; backfill pending".into(),
            ))
        }));
        let mut merged =
            merge_index_streams_in_row_order(vec![replica(vec![index_hit(b"a", b"1")]), remote]);
        let mut first = Box::pin(merged.next());

        assert!(
            matches!(futures::poll!(first.as_mut()), std::task::Poll::Pending),
            "a ready local head must wait for the remote's initial status"
        );
        status_tx
            .send(())
            .expect("the remote must still be waiting");
        let error = first
            .await
            .expect("remote staleness must produce an item")
            .expect_err("the delayed remote failure must precede the local hit");
        assert!(error.to_string().contains("not current"));
    }

    #[tokio::test]
    async fn index_readiness_probe_accepts_all_current_empty_sources() {
        let mut merged = merge_index_streams_in_row_order(vec![
            replica(Vec::new()),
            replica(Vec::new()),
            replica(Vec::new()),
        ]);

        assert!(
            merged.next().await.is_none(),
            "an empty-key miss on every current source must complete cleanly"
        );
    }

    /// Tripwire: the coordinator's index read may hold one head per node and
    /// the previous row, nothing that grows with the result.
    #[test]
    fn the_coordinator_index_read_holds_no_result_sized_collection() {
        let source = include_str!("range_read_stream.rs");
        let body = source
            .split("pub async fn coordinate_index_read_stream(")
            .nth(1)
            .and_then(|rest| rest.split("\n    }\n").next())
            .expect("coordinate_index_read_stream must exist");
        for forbidden in ["HashSet", "select_all", ".collect::<Vec"] {
            assert!(
                !body.contains(forbidden),
                "coordinate_index_read_stream must not use `{forbidden}`"
            );
        }
    }

    /// t_bf9b4adf: the index read must ask its replicas for a BOUNDED window.
    ///
    /// `max_chunks: 0` is unbounded on the wire. An index source spawned with
    /// it fire-hoses the whole posting list at a `STREAM_RECEIVER_BUFFER`-slot
    /// route, which `StreamRouter::route` fail-loud-closes, and the read dies
    /// as a retryable ReadTimeout. On the live cluster that killed every
    /// tenant-filtered count — ~103,000 rows on one index key, failing in
    /// 0.34s, reported to the user as "Memory is empty".
    ///
    /// The call site used to pass a literal `0` on the reasoning that an index
    /// walk continues by cursor rather than by window resume. True for a short
    /// posting list; for a long one the producer never gets to the cursor
    /// because the route is already closed.
    ///
    /// Source-level because `spawn_replica_fragment_stream` fires through a
    /// concrete `PeerManager` that a unit test cannot stand in for — the same
    /// reason the tripwire above this one reads the source. The end-to-end
    /// proof that a window is what saves this read lives in
    /// `streaming_e2e_tests`.
    #[test]
    fn the_index_read_requests_a_bounded_producer_window() {
        let source = include_str!("range_read_stream.rs");
        let body = source
            .split("pub async fn coordinate_index_read_stream(")
            .nth(1)
            .and_then(|rest| rest.split("\n    }\n").next())
            .expect("coordinate_index_read_stream must exist");
        assert!(
            body.contains("STREAM_WINDOW_CHUNKS"),
            "the index read must spawn its replica streams with a bounded \
             producer window, not an unbounded one"
        );
    }

    #[test]
    fn channel_closed_before_done_is_retryable_read_timeout() {
        // t_4b94ab56: a remote stream closing before Done must surface as a
        // RETRYABLE ReadTimeout (drivers/fmem retry the idempotent scan), not an
        // opaque `internal: ChannelClosedBeforeDone`.
        let e = next_remote_error(StreamConsumeError::ChannelClosedBeforeDone {
            delivered_done: 0,
            expected_done: 1,
        });
        match e.map_err(ClusterError::into_kind) {
            Err(crate::error::ClusterErrorKind::ReadTimeout {
                received,
                required,
                data_present,
                ..
            }) => {
                assert_eq!(received, 0);
                assert_eq!(required, 1);
                assert!(!data_present, "incomplete scan must signal retry");
            }
            other => panic!("expected retryable ReadTimeout, got {other:?}"),
        }
    }

    #[test]
    fn idle_timeout_is_retryable_read_timeout() {
        let e = next_remote_error(StreamConsumeError::IdleTimeout {
            request_id: 7,
            idle_timeout: std::time::Duration::from_secs(30),
        });
        assert!(matches!(
            e.as_ref().map_err(ClusterError::kind),
            Err(crate::error::ClusterErrorKind::ReadTimeout { .. })
        ));
    }

    #[test]
    fn decode_fault_stays_internal_non_retryable() {
        // A genuine protocol/decode bug must stay loud and non-retryable.
        let e = next_remote_error(StreamConsumeError::Decode(Box::new(
            crate::coordinator::stream_consumer::StreamDecodeFailure {
                request_id: 1,
                which: "RangeReadStreamChunk",
                message: "boom".to_string(),
            },
        )));
        assert!(matches!(
            e.as_ref().map_err(ClusterError::kind),
            Err(crate::error::ClusterErrorKind::Internal(_))
        ));
    }

    #[tokio::test]
    async fn truncated_remote_done_is_a_stream_error() {
        let (frame_tx, frame_rx) = mpsc::channel(4);
        let (partition_tx, _partition_rx) = mpsc::channel(4);
        let done = RangeReadStreamDonePayload {
            request_id: 42,
            total_chunks: 0,
            truncated: true,
            resume: None,
        };
        frame_tx
            .send(Message::RangeReadStreamDone(bytes::Bytes::from(
                bincode::serialize(&done).unwrap(),
            )))
            .await
            .unwrap();
        drop(frame_tx);

        let result = forward_remote_range_stream_inner(frame_rx, 42, 1, partition_tx).await;
        assert!(
            result.is_err(),
            "truncated Done must fail the remote stream instead of being accepted as success"
        );
    }

    /// A replica that fails after yielding a valid prefix must make the
    /// coordinator stream fail; the prefix must never be mistaken for a
    /// complete successful result.
    #[tokio::test]
    async fn nway_merge_surfaces_replica_failure_after_prefix() {
        let prefix = Partition {
            key: dk(b"alpha"),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(trow(1, b"prefix", 1000))],
        };
        let replica_prefix = Partition {
            key: dk(b"bravo"),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(trow(1, b"replica-prefix", 1000))],
        };
        let failing: BoxedFragmentStream = Box::pin(futures::stream::iter(vec![
            Ok(replica_prefix),
            Err(ClusterError::from(
                crate::error::ClusterErrorKind::ReadTimeout {
                    consistency: "QUORUM".into(),
                    received: 0,
                    required: 1,
                    data_present: true,
                },
            )),
        ]));
        let cursors = vec![
            FragmentCursor::new(Box::pin(stream_of(vec![prefix])) as BoxedFragmentStream),
            FragmentCursor::new(failing),
        ];
        let (tx, mut rx) = mpsc::channel(8);
        let driver = tokio::spawn(async move {
            run_fragment_merge_nway(
                cursors,
                1,
                tx,
                ferrosa_common::ClusteringComparator::from_types(["blob"]),
            )
            .await
        });

        let first = rx.recv().await.expect("prefix must be delivered");
        assert!(first.is_ok());
        let mut failure = None;
        while let Some(item) = rx.recv().await {
            if item.is_err() {
                failure = Some(item);
                break;
            }
        }
        let failure = failure.expect("replica failure must be delivered");
        assert!(
            matches!(
                failure.as_ref().map_err(ClusterError::kind),
                Err(crate::error::ClusterErrorKind::ReadTimeout { .. })
            ),
            "a failed replica must not become silent exhaustion: {failure:?}"
        );
        drop(rx);
        driver.await.unwrap();
    }

    /// t_a0f922a3 bug #2 (fail-loud guarantee): a per-replica source stream
    /// whose forwarder drops `remote_tx` WITHOUT setting `clean_end` (a panicked
    /// forwarder, or any close that neither delivered an error nor signalled
    /// exhaustion) must surface a LOUD error to the merge — never a silent end
    /// that the merge would read as "this replica is exhausted" (silent partial).
    #[tokio::test]
    async fn unclean_forwarder_close_yields_loud_error_not_silent_exhaustion() {
        let (tx, rx) = mpsc::channel::<crate::error::Result<Partition>>(4);
        let clean_end = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let host = uuid::Uuid::new_v4();

        // One real partition, then drop the sender WITHOUT setting clean_end —
        // models the forwarder task ending unexpectedly mid-scan.
        tx.send(Ok(Partition {
            key: dk(b"alpha"),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(trow(1, b"v", 1))],
        }))
        .await
        .unwrap();
        drop(tx);

        let mut stream = Box::pin(clean_end_guarded_stream(rx, clean_end, host));
        let first = stream.next().await.expect("first item");
        assert!(first.is_ok(), "the real partition must pass through");
        let terminal = stream
            .next()
            .await
            .expect("an unclean close must yield a terminal item, not None");
        assert!(
            matches!(
                terminal.as_ref().map_err(ClusterError::kind),
                Err(crate::error::ClusterErrorKind::Internal(_))
            ),
            "an unclean forwarder close must be a LOUD error, not silent exhaustion"
        );
        assert!(
            stream.next().await.is_none(),
            "after the one loud error the stream must end"
        );
    }

    /// The mirror of the above: a forwarder that ended cleanly (`clean_end`
    /// set) must close the source stream SILENTLY (`None`) so the merge reads it
    /// as genuine exhaustion — no spurious error on a healthy scan.
    #[tokio::test]
    async fn clean_forwarder_close_ends_stream_without_error() {
        let (tx, rx) = mpsc::channel::<crate::error::Result<Partition>>(4);
        let clean_end = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let host = uuid::Uuid::new_v4();

        tx.send(Ok(Partition {
            key: dk(b"alpha"),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(trow(1, b"v", 1))],
        }))
        .await
        .unwrap();
        // Genuine exhaustion: set the flag before dropping the sender.
        clean_end.store(true, std::sync::atomic::Ordering::Release);
        drop(tx);

        let mut stream = Box::pin(clean_end_guarded_stream(rx, clean_end, host));
        assert!(stream.next().await.expect("first item").is_ok());
        assert!(
            stream.next().await.is_none(),
            "a clean forwarder close must end the stream silently (genuine exhaustion)"
        );
    }

    fn dk(tok_seed: &[u8]) -> DecoratedKey {
        DecoratedKey::new(PartitionKey::from(tok_seed))
    }

    fn trow(clustering: i32, value: &[u8], ts: i64) -> Row {
        Row {
            clustering: clustering.to_be_bytes().to_vec(),
            cells: vec![(0, ferrosa_common::CellValue::live(value.to_vec(), ts))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(ts),
        }
    }

    /// Split a whole partition into `<= k`-row fragment `Partition`s per the
    /// wire contract: the first fragment carries the header (deletion +
    /// static row), later fragments carry `LIVE` / `None`.
    fn fragment_partition(p: &Partition, k: usize) -> Vec<Partition> {
        let mut out = Vec::new();
        let mut first = true;
        let mut chunks = p.rows.chunks(k).peekable();
        // Always emit at least one fragment so an empty / header-only
        // partition still carries its header.
        if chunks.peek().is_none() {
            out.push(Partition {
                key: p.key.clone(),
                deletion: p.deletion,
                static_row: p.static_row.clone(),
                rows: Vec::new(),
            });
            return out;
        }
        for chunk in chunks {
            if first {
                first = false;
                out.push(Partition {
                    key: p.key.clone(),
                    deletion: p.deletion,
                    static_row: p.static_row.clone(),
                    rows: chunk.to_vec(),
                });
            } else {
                out.push(Partition {
                    key: p.key.clone(),
                    deletion: DeletionTime::LIVE,
                    static_row: None,
                    rows: chunk.to_vec(),
                });
            }
        }
        out
    }

    fn stream_of(
        frags: Vec<Partition>,
    ) -> impl futures::Stream<Item = Result<Partition, ClusterError>> + Unpin {
        futures::stream::iter(frags.into_iter().map(Ok))
    }

    /// Flatten a fragment stream into whole partitions (one per key), the way
    /// the CQL row bridge does (append rows per item).
    fn flatten(frags: Vec<Partition>) -> Vec<Partition> {
        let mut out: Vec<Partition> = Vec::new();
        for f in frags {
            match out.last_mut() {
                Some(p) if p.key == f.key => p.rows.extend(f.rows),
                _ => out.push(f),
            }
        }
        out
    }

    /// Drive `run_fragment_merge` to completion over two in-memory fragment
    /// streams and collect the emitted fragments.
    async fn drive_merge(
        local: Vec<Partition>,
        remote: Vec<Partition>,
        k: usize,
    ) -> Vec<Partition> {
        let (tx, mut rx) = mpsc::channel(1024);
        let lc = FragmentCursor::new(stream_of(local));
        let rc = FragmentCursor::new(stream_of(remote));
        let driver = tokio::spawn(async move {
            run_fragment_merge(
                lc,
                rc,
                k,
                tx,
                ferrosa_common::ClusteringComparator::from_types(["blob"]),
            )
            .await
        });
        let mut out = Vec::new();
        while let Some(item) = rx.recv().await {
            out.push(item.expect("merge produced an error"));
        }
        driver.await.unwrap();
        out
    }

    /// A partition whose row count is an exact multiple of `k` is sent as
    /// exactly `rows / k` fragments, with no empty trailing fragment after the
    /// last full one. A partition with no rows still yields its header exactly
    /// once. t_1cd6a2a4: with `k = 1` the merge used to send `[row]` then `[]`
    /// for every one-row partition, so a consumer that counted stream items as
    /// partitions saw 8 for 4. RED as written: fails on the fragment shapes the
    /// merge emits, not on a missing symbol.
    #[tokio::test]
    async fn a_partition_filling_its_last_fragment_sends_no_empty_trailing_fragment() {
        let mut keys = [dk(b"alpha"), dk(b"bravo"), dk(b"charlie")];
        keys.sort();
        let part = |key: &DecoratedKey, n: u8| Partition {
            key: key.clone(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: (0..n)
                .map(|c| trow(i32::from(c), format!("v{c}").as_bytes(), 1000))
                .map(Arc::new)
                .collect(),
        };
        for (k, sizes) in [(1usize, [1u8, 1, 0]), (2, [4, 2, 0]), (3, [3, 6, 0])] {
            let input: Vec<Partition> = keys
                .iter()
                .zip(sizes)
                .map(|(key, n)| part(key, n))
                .collect();
            let frags = drive_merge(input.clone(), input, k).await;
            let shape: Vec<(DecoratedKey, usize)> = frags
                .iter()
                .map(|f| (f.key.clone(), f.rows.len()))
                .collect();
            let mut expected = Vec::new();
            for (key, n) in keys.iter().zip(sizes) {
                let n = usize::from(n);
                if n == 0 {
                    expected.push((key.clone(), 0));
                }
                for _ in 0..n / k {
                    expected.push((key.clone(), k));
                }
            }
            assert_eq!(
                shape, expected,
                "k={k} sizes={sizes:?}: fragments (key, rows) sent"
            );
        }
    }

    /// The fragment-aware cross-replica merge must reproduce, per token, the
    /// whole-partition `merge_partitions(vec![local, remote], &ferrosa_common::ClusteringComparator::from_types(["blob"]))` result —
    /// byte-identical after flattening — for LWW conflicts, tombstones,
    /// static rows, and disjoint tokens, across several `k`.
    #[tokio::test]
    async fn fragment_cross_replica_merge_equiv_whole_partition_merge() {
        // Token-ordered keys. (DecoratedKey orders by token then key bytes;
        // we sort our inputs by key to feed both streams in order.)
        let mut keys = [dk(b"alpha"), dk(b"bravo"), dk(b"charlie"), dk(b"delta")];
        keys.sort();

        // key0: LWW conflict on shared clustering keys (remote newer wins on evens).
        let local0 = Partition {
            key: keys[0].clone(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: (0..30)
                .map(|c| trow(c, format!("L{c}").as_bytes(), 1000))
                .map(Arc::new)
                .collect(),
        };
        let remote0 = Partition {
            key: keys[0].clone(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: (0..30)
                .filter(|c| c % 2 == 0)
                .map(|c| trow(c, format!("R{c}").as_bytes(), 2000))
                .map(Arc::new)
                .collect(),
        };
        // key1: local-only (disjoint token from remote).
        let local1 = Partition {
            key: keys[1].clone(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: (0..12)
                .map(|c| trow(c, format!("x{c}").as_bytes(), 1500))
                .map(Arc::new)
                .collect(),
        };
        // key2: remote-only.
        let remote2 = Partition {
            key: keys[2].clone(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: (0..7)
                .map(|c| trow(c, format!("y{c}").as_bytes(), 1500))
                .map(Arc::new)
                .collect(),
        };
        // key3: both sides, with a static row on local and a partition
        // tombstone on remote suppressing local's older rows.
        let mut local3 = Partition {
            key: keys[3].clone(),
            deletion: DeletionTime::LIVE,
            static_row: Some(Row {
                clustering: vec![],
                cells: vec![(0, ferrosa_common::CellValue::live(b"st".to_vec(), 9000))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::NONE,
            }),
            rows: (0..20)
                .map(|c| trow(c, format!("o{c}").as_bytes(), 1000))
                .map(Arc::new)
                .collect(),
        };
        // The test keys are opaque bytes: a `blob` clustering column.
        let blob = ferrosa_common::ClusteringComparator::from_types(["blob"]);
        local3
            .rows
            .sort_by(|a, b| blob.compare(&a.clustering, &b.clustering));
        let remote3 = Partition {
            key: keys[3].clone(),
            deletion: DeletionTime::new(1500, 100), // suppresses local's ts=1000 rows
            static_row: None,
            rows: (20..40)
                .map(|c| trow(c, format!("n{c}").as_bytes(), 3000))
                .map(Arc::new)
                .collect(),
        };

        // Whole-partition reference per token.
        let reference = {
            let mut r = vec![
                ferrosa_storage::merge::merge_partitions(
                    vec![local0.clone(), remote0.clone()],
                    &ferrosa_common::ClusteringComparator::from_types(["blob"]),
                ),
                local1.clone(),
                remote2.clone(),
                ferrosa_storage::merge::merge_partitions(
                    vec![local3.clone(), remote3.clone()],
                    &ferrosa_common::ClusteringComparator::from_types(["blob"]),
                ),
            ];
            r.sort_by(|a, b| a.key.cmp(&b.key));
            r
        };

        let mut local_whole = [local0, local1, local3];
        local_whole.sort_by(|a, b| a.key.cmp(&b.key));
        let mut remote_whole = [remote0, remote2, remote3];
        remote_whole.sort_by(|a, b| a.key.cmp(&b.key));

        for k in [1usize, 2, 3, 8, 1024] {
            let local_frags: Vec<Partition> = local_whole
                .iter()
                .flat_map(|p| fragment_partition(p, k))
                .collect();
            let remote_frags: Vec<Partition> = remote_whole
                .iter()
                .flat_map(|p| fragment_partition(p, k))
                .collect();

            let emitted = drive_merge(local_frags, remote_frags, k).await;
            // No emitted fragment exceeds k rows (bounded memory contract).
            for f in &emitted {
                assert!(
                    f.rows.len() <= k,
                    "emitted fragment {} exceeds k={k}",
                    f.rows.len()
                );
            }
            let merged = flatten(emitted);
            assert_eq!(
                merged, reference,
                "fragment cross-replica merge(k={k}) diverged from whole-partition merge"
            );
        }
    }

    /// Drive an N-way fragment merge over several in-memory fragment streams
    /// and collect the emitted fragments. Mirrors `drive_merge` for the 2-way
    /// case; the N-way merge core is `run_fragment_merge_nway`.
    async fn drive_merge_nway(sources: Vec<Vec<Partition>>, k: usize) -> Vec<Partition> {
        let (tx, mut rx) = mpsc::channel(1024);
        let cursors: Vec<FragmentCursor<_>> = sources
            .into_iter()
            .map(|s| FragmentCursor::new(stream_of(s)))
            .collect();
        let driver = tokio::spawn(async move {
            run_fragment_merge_nway(
                cursors,
                k,
                tx,
                ferrosa_common::ClusteringComparator::from_types(["blob"]),
            )
            .await
        });
        let mut out = Vec::new();
        while let Some(item) = rx.recv().await {
            out.push(item.expect("nway merge produced an error"));
        }
        driver.await.unwrap();
        out
    }

    struct OneFragmentThenPending {
        first: Option<Partition>,
        parked: Option<tokio::sync::oneshot::Sender<()>>,
    }

    impl futures::Stream for OneFragmentThenPending {
        type Item = Result<Partition, ClusterError>;

        fn poll_next(
            mut self: Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Self::Item>> {
            if let Some(first) = self.first.take() {
                return std::task::Poll::Ready(Some(Ok(first)));
            }
            if let Some(parked) = self.parked.take() {
                let _ = parked.send(());
            }
            std::task::Poll::Pending
        }
    }

    /// Deterministic pin for t_577dd385 / t_3fc6be3c: after the merge has
    /// delivered a prefix and then parks in `FragmentCursor::ensure_peeked` on
    /// a stalled source, dropping the consumer must still abort the merge. If
    /// `run_fragment_merge_nway` stops racing the core merge against
    /// `out_tx.closed()`, this test hangs until the timeout fires.
    #[tokio::test]
    async fn nway_merge_consumer_drop_aborts_when_parked_on_stalled_source() {
        let mut keys = [dk(b"alpha"), dk(b"bravo")];
        keys.sort();

        let prefix = Partition {
            key: keys[0].clone(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(trow(0, b"prefix", 1000))],
        };
        let stalled = Partition {
            key: keys[1].clone(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(trow(0, b"stalled", 1000))],
        };
        let (parked_tx, parked_rx) = tokio::sync::oneshot::channel();
        let stalled_stream = OneFragmentThenPending {
            first: Some(stalled),
            parked: Some(parked_tx),
        };
        let cursors: Vec<FragmentCursor<BoxedFragmentStream>> = vec![
            FragmentCursor::new(stream_of(vec![prefix])).boxed(),
            FragmentCursor::new(stalled_stream).boxed(),
        ];

        let (tx, mut rx) = mpsc::channel(8);
        let driver = tokio::spawn(async move {
            run_fragment_merge_nway(
                cursors,
                1,
                tx,
                ferrosa_common::ClusteringComparator::from_types(["blob"]),
            )
            .await
        });

        let first = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .expect("merge must deliver the finite prefix before parking")
            .expect("merge output channel must stay open until the prefix is delivered")
            .expect("prefix fragment must be successful");
        assert_eq!(first.key, keys[0]);
        assert_eq!(first.rows.len(), 1);

        tokio::time::timeout(std::time::Duration::from_secs(1), parked_rx)
            .await
            .expect("merge must park on the stalled source after delivering the prefix")
            .expect("stalled source must signal the parked poll");

        drop(rx);
        tokio::time::timeout(std::time::Duration::from_secs(1), driver)
            .await
            .expect("consumer drop must abort the merge while it is parked on a stalled source")
            .expect("merge task must not panic");
    }

    /// Bug B regression over REAL captured typed_edges SSTables (t_paging_cursor).
    ///
    /// Loads each of the 3 nodes' real SSTable set, builds one per-node
    /// `RangeMerger` (= one replica's fragmented producer), drains each into the
    /// exact `<= k`-row fragment shape the wire delivers, then drives the REAL
    /// coordinator `run_fragment_merge_nway` PER PAGE with a mid-partition paging
    /// cursor (skip-≤-last, resume by (partition_key, clustering)) — the exact
    /// coordinated paged SCAN path. The paged union must equal the whole-scan
    /// distinct row set (ground truth: 21168 rows, identical on all replicas).
    ///
    /// This is the row-scan counterpart to the storage-level COUNT regression
    /// `store::count_range_metadata_merger_dedups_real_typed_edges_sstables`:
    /// both the COUNT metadata merger and this row-scan merger were broken by the
    /// same range-merger run fusion on non-byte-comparable SSTable bounds
    /// (COUNT over-counted; the paged SCAN over-dropped). Reverting
    /// `partition_into_disjoint_runs` to the pre-`c8035d37` raw-bytes
    /// `group_disjoint_runs` makes this test drop genuine rows (demonstrated RED:
    /// "DROPPED 5 genuine rows"); the shipped decode-guarded
    /// `group_disjoint_runs_by_key` fixes both.
    ///
    /// Live-infra opt-in (Test Policy): captured SSTables are not checked in.
    /// Enable with `--features live-infra-tests` and point
    /// `FERROSA_TEST_TYPED_EDGES_DIR` at a directory containing `node1/`,
    /// `node2/`, `node3/` subdirs of captured `*-Data.db` + siblings (e.g. the
    /// `repair-tie-divergence` capture). Fails loud when the feature is enabled
    /// but the fixture is absent — never a silent skip.
    #[cfg(feature = "live-infra-tests")]
    #[tokio::test]
    async fn real_typed_edges_paged_scan_delivers_every_distinct_row() {
        use std::collections::BTreeSet;
        use std::sync::Arc;

        use ferrosa_sstable::reader::{SSTableComponents, SSTableReader};

        type Rdr = SSTableReader<Vec<u8>>;

        let dir_var = std::env::var("FERROSA_TEST_TYPED_EDGES_DIR").unwrap_or_default();
        assert!(
            !dir_var.is_empty(),
            "FERROSA_TEST_TYPED_EDGES_DIR unset. This live-infra regression needs the captured \
             agent_memory.typed_edges SSTables. Set FERROSA_TEST_TYPED_EDGES_DIR=<dir containing \
             node1/ node2/ node3/ subdirs of *-Data.db + sibling components> (e.g. the \
             repair-tie-divergence capture)."
        );
        let base = std::path::PathBuf::from(&dir_var);
        let node_dirs = ["node1", "node2", "node3"];
        assert!(
            base.join("node1").is_dir(),
            "FERROSA_TEST_TYPED_EDGES_DIR={} must contain node1/ node2/ node3/ capture subdirs",
            base.display()
        );

        fn open_node(dir: &std::path::Path) -> Vec<Arc<Rdr>> {
            let mut entries: Vec<_> = std::fs::read_dir(dir)
                .unwrap()
                .filter_map(|e| e.ok())
                .map(|e| e.path())
                .filter(|p| p.to_str().map(|s| s.ends_with("-Data.db")).unwrap_or(false))
                .collect();
            entries.sort();
            let mut readers = Vec::new();
            for path in &entries {
                let name = path.file_name().unwrap().to_str().unwrap().to_string();
                let gen = name.trim_end_matches("-Data.db");
                let dir_s = dir.to_str().unwrap();
                let read =
                    |s: &str| std::fs::read(format!("{dir_s}/{gen}-{s}")).unwrap_or_default();
                let ci = std::fs::read(format!("{dir_s}/{gen}-CompressionInfo.db")).ok();
                let comp = SSTableComponents {
                    data: read("Data.db"),
                    partitions: read("Partitions.db"),
                    rows: read("Rows.db"),
                    filter: read("Filter.db"),
                    compression_info: ci,
                    statistics: read("Statistics.db"),
                };
                if let Ok(r) = SSTableReader::open(comp) {
                    readers.push(Arc::new(r));
                }
            }
            assert!(
                !readers.is_empty(),
                "no SSTables opened in {}",
                dir.display()
            );
            readers
        }

        // Drain one node's RangeMerger (bounded by `start`) into `<= k`-row
        // fragment `Partition`s — the exact shape the remote producer ships and
        // the local iterator yields.
        fn node_fragments(
            readers: &[Arc<Rdr>],
            start: Option<ferrosa_common::key::DecoratedKey>,
            k: usize,
        ) -> Vec<Partition> {
            let mut merger = ferrosa_storage::range_merger::merger_for_sources(
                Box::new(std::iter::empty()),
                Vec::new(),
                readers,
                start,
                None,
                ferrosa_common::ClusteringComparator::from_types(["blob"]),
            )
            .unwrap();
            let mut out = Vec::new();
            while let Some(f) = merger.next_fragment(k).unwrap() {
                out.push(Partition {
                    key: f.key,
                    deletion: f.deletion,
                    static_row: f.static_row,
                    rows: f.rows,
                });
            }
            out
        }

        let nodes: Vec<Vec<Arc<Rdr>>> =
            node_dirs.iter().map(|n| open_node(&base.join(n))).collect();

        // Ground truth: distinct (token, pk, clustering) across all nodes.
        let mut ground: BTreeSet<(i64, Vec<u8>, Vec<u8>)> = BTreeSet::new();
        for readers in &nodes {
            for frag in node_fragments(readers, None, 256) {
                let tok = frag.key.token.0;
                let pk = frag.key.key.as_bytes().to_vec();
                for r in &frag.rows {
                    ground.insert((tok, pk.clone(), r.clustering.clone()));
                }
            }
        }
        assert_eq!(
            ground.len(),
            21168,
            "ground-truth distinct rows must be 21168 (forensic capture)"
        );

        // Coordinated paged scan: per page, build the resume-bounded per-node
        // fragment streams, drive the REAL run_fragment_merge_nway, apply the
        // skip-≤-cursor + page bound, advancing an inclusive (pk, clustering)
        // cursor. Union of all pages must equal ground truth.
        for &k in &[64usize, 256] {
            for &page_size in &[250usize, 1000, 7000] {
                let mut cursor: Option<(ferrosa_common::key::DecoratedKey, Vec<u8>)> = None;
                let mut seen: BTreeSet<(i64, Vec<u8>, Vec<u8>)> = BTreeSet::new();
                let mut delivered = 0usize;
                let max_pages = ground.len() / page_size + 4;
                let mut pages = 0usize;

                loop {
                    pages += 1;
                    assert!(
                        pages <= max_pages,
                        "paging did not terminate (k={k}, page_size={page_size})"
                    );

                    let start_key = cursor.as_ref().map(|(dk, _)| dk.clone());
                    let sources: Vec<Vec<Partition>> = nodes
                        .iter()
                        .map(|r| node_fragments(r, start_key.clone(), k))
                        .collect();
                    let emitted = drive_merge_nway(sources, k).await;
                    let merged = flatten_to_rows(&flatten(emitted));

                    let mut took = 0usize;
                    for (pk, ck, _row) in merged.into_iter() {
                        if let Some((cpk, cck)) = cursor.as_ref() {
                            if (&pk, &ck) <= (cpk, cck) {
                                continue;
                            }
                        }
                        seen.insert((pk.token.0, pk.key.as_bytes().to_vec(), ck.clone()));
                        delivered += 1;
                        cursor = Some((pk, ck));
                        took += 1;
                        if took == page_size {
                            break;
                        }
                    }
                    if took == 0 {
                        break;
                    }
                }

                let missing = ground.difference(&seen).count();
                assert_eq!(
                    missing, 0,
                    "coordinated paged scan (k={k}, page_size={page_size}) DROPPED {missing} genuine rows \
                     (delivered={delivered}, distinct_seen={}, ground={}) — Bug B",
                    seen.len(),
                    ground.len()
                );
                assert_eq!(
                    seen.len(),
                    ground.len(),
                    "paged scan distinct rows must equal ground truth (k={k}, page_size={page_size})"
                );
            }
        }
    }

    /// Bug B repro (t_paging_cursor): a WIDE partition, identical on every
    /// replica (the typed_edges shape — 21168 rows, the SAME set on all 3
    /// replicas, re-written across many SSTables), must merge to EXACTLY its
    /// distinct row set once. Each replica delivers the whole wide partition as
    /// a long run of `<= k`-row fragments; the coordinator's N-way merge folds
    /// the identical rows across replicas. If the merge drops genuine rows
    /// during dedup (Bug B: paged SCAN under-delivers a non-deterministic
    /// subset), the flattened output has fewer rows than the distinct set.
    #[tokio::test]
    async fn nway_merge_wide_partition_identical_on_all_replicas_delivers_every_row() {
        let key = dk(b"typed_edges_partition");
        // A single wide partition with many distinct clustering keys, IDENTICAL
        // on every replica. Use a 2-byte clustering so ordering is by full
        // byte string, exercising the same clustering comparison as real edges.
        let n_rows: i32 = 500;
        let whole = Partition {
            key: key.clone(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: (0..n_rows)
                .map(|c| Row {
                    clustering: (c as u16).to_be_bytes().to_vec(),
                    cells: vec![(
                        0,
                        ferrosa_common::CellValue::live(format!("e{c}").into_bytes(), 1000),
                    )],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(1000),
                })
                .map(Arc::new)
                .collect(),
        };

        // Distinct-row reference: exactly n_rows rows, one per clustering.
        let reference_rows = n_rows as usize;

        // The producer fragment cap on each replica is INDEPENDENT of how many
        // replicas we merge. Exercise several k, including k that does not
        // divide n_rows so fragment boundaries fall at awkward offsets, and
        // several replica counts (1..=3, matching RF=3).
        for replicas in [1usize, 2, 3] {
            for k in [1usize, 2, 3, 7, 64, 500] {
                let sources: Vec<Vec<Partition>> = (0..replicas)
                    .map(|_| fragment_partition(&whole, k))
                    .collect();
                let emitted = drive_merge_nway(sources, k).await;
                for f in &emitted {
                    assert!(
                        f.rows.len() <= k,
                        "emitted fragment {} exceeds k={k}",
                        f.rows.len()
                    );
                }
                let merged = flatten(emitted);
                let got_rows: usize = merged.iter().map(|p| p.rows.len()).sum();
                // Rows must be exactly the distinct set — no drops, no dups.
                assert_eq!(
                    got_rows, reference_rows,
                    "wide identical-replica merge (replicas={replicas}, k={k}) delivered {got_rows} rows, expected {reference_rows} (Bug B: dropped genuine rows during dedup)"
                );
                // And every clustering key present exactly once, in order.
                let mut clusterings: Vec<Vec<u8>> = merged
                    .iter()
                    .flat_map(|p| p.rows.iter().map(|r| r.clustering.clone()))
                    .collect();
                let distinct: std::collections::BTreeSet<Vec<u8>> =
                    clusterings.iter().cloned().collect();
                assert_eq!(
                    clusterings.len(),
                    distinct.len(),
                    "duplicate clustering emitted (replicas={replicas}, k={k})"
                );
                let sorted = {
                    let mut c = clusterings.clone();
                    c.sort();
                    c
                };
                clusterings.dedup();
                assert_eq!(
                    clusterings, sorted,
                    "clusterings not in sorted order (replicas={replicas}, k={k})"
                );
            }
        }
    }

    /// The N-way (multi-replica) fragment merge must reproduce, per token, the
    /// whole-partition `merge_partitions(vec![s0, s1, s2], &ferrosa_common::ClusteringComparator::from_types(["blob"]))` result —
    /// byte-identical after flattening — for LWW across THREE replicas,
    /// tombstones, static rows, and disjoint tokens, across several `k`, while
    /// no emitted fragment exceeds `k` rows (bounded memory across all sources).
    /// Bug B repro #3: a WIDE partition present on every replica but fragmented
    /// with DIFFERENT k per replica (mirrors the real cluster: each node's
    /// SSTable layout yields different fragment boundaries), plus header-only
    /// leading fragments on some replicas. The N-way merge must still deliver
    /// every distinct row exactly once regardless of how boundaries interleave.
    #[tokio::test]
    async fn nway_merge_wide_partition_misaligned_fragment_boundaries_no_drop() {
        let key = dk(b"typed_edges_partition");
        let n_rows: i32 = 400;
        let mk_row = |c: i32, ts: i64| Row {
            clustering: (c as u16).to_be_bytes().to_vec(),
            cells: vec![(
                0,
                ferrosa_common::CellValue::live(format!("e{c}").into_bytes(), ts),
            )],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(ts),
        };
        let whole = |ts: i64| Partition {
            key: key.clone(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: (0..n_rows).map(|c| mk_row(c, ts)).map(Arc::new).collect(),
        };
        // Three replicas, identical row SET, but each fragmented at a DIFFERENT
        // k so boundaries never line up. The coordinator merge k is yet another
        // value.
        for merge_k in [1usize, 2, 3, 7, 64] {
            let s0 = fragment_partition(&whole(1000), 5);
            let s1 = fragment_partition(&whole(1000), 8);
            let s2 = fragment_partition(&whole(1000), 13);
            let emitted = drive_merge_nway(vec![s0, s1, s2], merge_k).await;
            for f in &emitted {
                assert!(
                    f.rows.len() <= merge_k,
                    "fragment {} exceeds merge_k={merge_k}",
                    f.rows.len()
                );
            }
            let merged = flatten(emitted);
            let total: usize = merged.iter().map(|p| p.rows.len()).sum();
            assert_eq!(
                total, n_rows as usize,
                "misaligned-boundary merge (merge_k={merge_k}) delivered {total} rows, expected {n_rows}"
            );
        }
    }

    /// Bug B repro #2: a WIDE partition whose rows are split into DISJOINT
    /// subsets across replicas (union = the full distinct set — the "rows
    /// re-written across N SSTables, no single replica has all rows" shape),
    /// fragmented at small k. The N-way merge must deliver the UNION exactly
    /// once. If it drops rows it under-delivers a subset (Bug B).
    #[tokio::test]
    async fn nway_merge_wide_partition_disjoint_subsets_delivers_union() {
        let key = dk(b"typed_edges_partition");
        let n_rows: i32 = 300;
        let mk_row = |c: i32| Row {
            clustering: (c as u16).to_be_bytes().to_vec(),
            cells: vec![(
                0,
                ferrosa_common::CellValue::live(format!("e{c}").into_bytes(), 1000),
            )],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1000),
        };
        // 3 replicas, each holds rows where c % 3 == replica_idx AND, to model
        // "re-written across SSTables", each also re-includes a shared overlap
        // band (c < 30) so the same clustering appears on multiple replicas.
        for k in [1usize, 2, 3, 5, 7, 64] {
            let sources: Vec<Vec<Partition>> = (0..3usize)
                .map(|r| {
                    let rows: Vec<Row> = (0..n_rows)
                        .filter(|c| (*c % 3) as usize == r || *c < 30)
                        .map(mk_row)
                        .collect();
                    let whole = Partition {
                        key: key.clone(),
                        deletion: DeletionTime::LIVE,
                        static_row: None,
                        rows: rows.into_iter().map(Arc::new).collect(),
                    };
                    fragment_partition(&whole, k)
                })
                .collect();
            let emitted = drive_merge_nway(sources, k).await;
            for f in &emitted {
                assert!(f.rows.len() <= k, "fragment {} exceeds k={k}", f.rows.len());
            }
            let merged = flatten(emitted);
            let got: std::collections::BTreeSet<Vec<u8>> = merged
                .iter()
                .flat_map(|p| p.rows.iter().map(|r| r.clustering.clone()))
                .collect();
            let expect: std::collections::BTreeSet<Vec<u8>> = (0..n_rows)
                .map(|c| (c as u16).to_be_bytes().to_vec())
                .collect();
            let total_emitted: usize = merged.iter().map(|p| p.rows.len()).sum();
            assert_eq!(
                got,
                expect,
                "disjoint-subset merge (k={k}) dropped rows: got {} distinct, expected {}",
                got.len(),
                expect.len()
            );
            assert_eq!(
                total_emitted,
                expect.len(),
                "disjoint-subset merge (k={k}) emitted {total_emitted} rows (dup or drop), expected {}",
                expect.len()
            );
        }
    }

    /// The N-way (multi-replica) fragment merge must reproduce, per token, the
    /// whole-partition `merge_partitions(vec![s0, s1, s2], &ferrosa_common::ClusteringComparator::from_types(["blob"]))` result —
    #[tokio::test]
    async fn fragment_nway_replica_merge_equiv_whole_partition_merge() {
        let mut keys = [dk(b"alpha"), dk(b"bravo"), dk(b"charlie"), dk(b"delta")];
        keys.sort();

        // key0: 3-way LWW — s2 newest wins on its keys, s1 beats s0 on overlap.
        let s0k0 = Partition {
            key: keys[0].clone(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: (0..30)
                .map(|c| trow(c, format!("a{c}").as_bytes(), 1000))
                .map(Arc::new)
                .collect(),
        };
        let s1k0 = Partition {
            key: keys[0].clone(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: (0..30)
                .filter(|c| c % 2 == 0)
                .map(|c| trow(c, format!("b{c}").as_bytes(), 2000))
                .map(Arc::new)
                .collect(),
        };
        let s2k0 = Partition {
            key: keys[0].clone(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: (0..30)
                .filter(|c| c % 3 == 0)
                .map(|c| trow(c, format!("c{c}").as_bytes(), 3000))
                .map(Arc::new)
                .collect(),
        };
        // key1: only s1 has it (disjoint).
        let s1k1 = Partition {
            key: keys[1].clone(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: (0..9)
                .map(|c| trow(c, format!("d{c}").as_bytes(), 1500))
                .map(Arc::new)
                .collect(),
        };
        // key2: s0 + s2, with a partition tombstone on s2 suppressing s0's old rows.
        let s0k2 = Partition {
            key: keys[2].clone(),
            deletion: DeletionTime::LIVE,
            static_row: Some(Row {
                clustering: vec![],
                cells: vec![(0, ferrosa_common::CellValue::live(b"st".to_vec(), 9000))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::NONE,
            }),
            rows: (0..20)
                .map(|c| trow(c, format!("o{c}").as_bytes(), 1000))
                .map(Arc::new)
                .collect(),
        };
        let s2k2 = Partition {
            key: keys[2].clone(),
            deletion: DeletionTime::new(1500, 100),
            static_row: None,
            rows: (20..36)
                .map(|c| trow(c, format!("n{c}").as_bytes(), 3000))
                .map(Arc::new)
                .collect(),
        };

        let reference = {
            let mut r = vec![
                ferrosa_storage::merge::merge_partitions(
                    vec![s0k0.clone(), s1k0.clone(), s2k0.clone()],
                    &ferrosa_common::ClusteringComparator::from_types(["blob"]),
                ),
                s1k1.clone(),
                ferrosa_storage::merge::merge_partitions(
                    vec![s0k2.clone(), s2k2.clone()],
                    &ferrosa_common::ClusteringComparator::from_types(["blob"]),
                ),
            ];
            r.sort_by(|a, b| a.key.cmp(&b.key));
            r
        };

        let mut s0 = [s0k0, s0k2];
        s0.sort_by(|a, b| a.key.cmp(&b.key));
        let mut s1 = [s1k0, s1k1];
        s1.sort_by(|a, b| a.key.cmp(&b.key));
        let s2 = [s2k0, s2k2]; // already key-sorted (keys[0] < keys[2])

        for k in [1usize, 2, 3, 7, 8, 1024] {
            let frag = |ps: &[Partition]| -> Vec<Partition> {
                ps.iter().flat_map(|p| fragment_partition(p, k)).collect()
            };
            let emitted = drive_merge_nway(vec![frag(&s0), frag(&s1), frag(&s2)], k).await;
            for f in &emitted {
                assert!(
                    f.rows.len() <= k,
                    "emitted fragment {} exceeds k={k}",
                    f.rows.len()
                );
            }
            let merged = flatten(emitted);
            assert_eq!(
                merged, reference,
                "N-way fragment merge(k={k}) diverged from whole-partition merge"
            );
        }
    }

    /// A merged row, flattened to (decorated_key, clustering, row) so the paging
    /// simulation can compare against the whole-merge reference and apply the
    /// skip-≤-last cursor in true (token, clustering) order, exactly as the CQL
    /// paging collector does.
    fn flatten_to_rows(parts: &[Partition]) -> Vec<(DecoratedKey, Vec<u8>, Arc<Row>)> {
        let mut out = Vec::new();
        for p in parts {
            for r in &p.rows {
                out.push((p.key.clone(), r.clustering.clone(), r.clone()));
            }
        }
        out
    }

    /// Start-bound a whole partition source at the inclusive resume cursor,
    /// mirroring the producer-side `range_iter_fragmented(start, ..)` (which is
    /// bounded in TOKEN order, since `start` is a `DecoratedKey`): keep
    /// partitions with key >= cursor key in token order; in the cursor's own
    /// partition keep only rows with clustering > cursor.ck.
    fn resume_source(
        src: &[Partition],
        cursor: &Option<(DecoratedKey, Vec<u8>)>,
    ) -> Vec<Partition> {
        let Some((ckey, ck)) = cursor else {
            return src.to_vec();
        };
        let mut out = Vec::new();
        for p in src {
            if p.key < *ckey {
                continue;
            }
            let mut p2 = p.clone();
            if p.key == *ckey {
                // Inclusive re-seek lands on the cursor partition; drop rows
                // already past the cursor's clustering.
                // Test keys are opaque bytes: a `blob` clustering column.
                let blob = ferrosa_common::ClusteringComparator::from_types(["blob"]);
                p2.rows.retain(|r| blob.compare(&r.clustering, ck).is_gt());
            }
            out.push(p2);
        }
        out
    }

    /// Paged N-way traversal must equal the whole N-way merge — no gaps, no
    /// duplicates — including a wide partition replicated across ALL sources and
    /// spanning multiple pages. The simulation drives the real
    /// `run_fragment_merge_nway` once per page over start-bounded sources, takes
    /// `page_size` merged rows, advances an inclusive (partition_key, clustering)
    /// cursor, and concatenates the pages. This is exactly the resume contract
    /// the CQL paging collector applies on top of the coordinator stream.
    #[tokio::test]
    async fn paged_nway_traversal_equals_whole_nway_merge() {
        let mut keys = [dk(b"alpha"), dk(b"bravo"), dk(b"charlie"), dk(b"delta")];
        keys.sort();

        // keys[0]: WIDE partition replicated across all 3 sources, with 3-way
        // LWW overlap, so a page boundary can fall mid-partition.
        let wide = |tag: char, modulo: i32, ts: i64| Partition {
            key: keys[0].clone(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: (0..50)
                .filter(|c| c % modulo == 0)
                .map(|c| trow(c, format!("{tag}{c}").as_bytes(), ts))
                .map(Arc::new)
                .collect(),
        };
        let s0w = wide('a', 1, 1000); // every clustering
        let s1w = wide('b', 2, 2000); // evens, newer
        let s2w = wide('c', 3, 3000); // multiples of 3, newest

        // keys[1]: only s1. keys[2]: s0 + s2 with a partition tombstone on s2.
        let s1k1 = Partition {
            key: keys[1].clone(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: (0..9)
                .map(|c| trow(c, format!("d{c}").as_bytes(), 1500))
                .map(Arc::new)
                .collect(),
        };
        let s0k2 = Partition {
            key: keys[2].clone(),
            deletion: DeletionTime::LIVE,
            static_row: Some(Row {
                clustering: vec![],
                cells: vec![(0, ferrosa_common::CellValue::live(b"st".to_vec(), 9000))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::NONE,
            }),
            rows: (0..20)
                .map(|c| trow(c, format!("o{c}").as_bytes(), 1000))
                .map(Arc::new)
                .collect(),
        };
        let s2k2 = Partition {
            key: keys[2].clone(),
            deletion: DeletionTime::new(1500, 100),
            static_row: None,
            rows: (20..36)
                .map(|c| trow(c, format!("n{c}").as_bytes(), 3000))
                .map(Arc::new)
                .collect(),
        };

        let mut s0 = vec![s0w.clone(), s0k2.clone()];
        s0.sort_by(|a, b| a.key.cmp(&b.key));
        let mut s1 = vec![s1w.clone(), s1k1.clone()];
        s1.sort_by(|a, b| a.key.cmp(&b.key));
        let s2 = vec![s2w.clone(), s2k2.clone()];

        // Whole-merge reference: rows in (token, clustering) order, post-LWW.
        let k_ref = 8usize;
        let whole = {
            let frag = |ps: &[Partition]| -> Vec<Partition> {
                ps.iter()
                    .flat_map(|p| fragment_partition(p, k_ref))
                    .collect()
            };
            let emitted = drive_merge_nway(vec![frag(&s0), frag(&s1), frag(&s2)], k_ref).await;
            flatten_to_rows(&flatten(emitted))
        };

        // Page across several page sizes and fragment caps. The fragment cap k
        // is independent of page_size — both must be respected.
        for page_size in [1usize, 3, 7, 50] {
            for k in [1usize, 4, 8] {
                let mut cursor: Option<(DecoratedKey, Vec<u8>)> = None;
                let mut paged: Vec<(DecoratedKey, Vec<u8>, Arc<Row>)> = Vec::new();

                // Hard iteration cap: at most one page per reference row, plus a
                // final empty page. Guards against a paging bug looping forever.
                let max_pages = whole.len() + 2;
                let mut pages = 0usize;
                loop {
                    pages += 1;
                    assert!(pages <= max_pages, "paging did not terminate");

                    let frag = |ps: &[Partition]| -> Vec<Partition> {
                        resume_source(ps, &cursor)
                            .iter()
                            .flat_map(|p| fragment_partition(p, k))
                            .collect()
                    };
                    let emitted = drive_merge_nway(vec![frag(&s0), frag(&s1), frag(&s2)], k).await;
                    for f in &emitted {
                        assert!(f.rows.len() <= k, "fragment {} exceeds k={k}", f.rows.len());
                    }
                    let merged = flatten_to_rows(&flatten(emitted));

                    // Skip rows already emitted (<= cursor) in (token,
                    // clustering) order, then take a page.
                    let mut took = 0usize;
                    for (pk, ck, row) in merged.into_iter() {
                        if let Some((cpk, cck)) = cursor.as_ref() {
                            if (&pk, &ck) <= (cpk, cck) {
                                continue;
                            }
                        }
                        paged.push((pk.clone(), ck.clone(), row));
                        cursor = Some((pk, ck));
                        took += 1;
                        if took == page_size {
                            break;
                        }
                    }
                    if took == 0 {
                        break; // drained
                    }
                }

                assert_eq!(
                    paged, whole,
                    "paged N-way traversal (page_size={page_size}, k={k}) diverged from whole merge"
                );
            }
        }
    }

    /// Drive an N-way merge then the streaming per-partition row cap, collecting
    /// the capped fragments — mirrors the coordinator's capped multi-replica path.
    async fn drive_merge_nway_capped(
        sources: Vec<Vec<Partition>>,
        k: usize,
        row_limit: usize,
    ) -> Vec<Partition> {
        let (mid_tx, mid_rx) = mpsc::channel(1024);
        let cursors: Vec<FragmentCursor<_>> = sources
            .into_iter()
            .map(|s| FragmentCursor::new(stream_of(s)))
            .collect();
        let driver = tokio::spawn(async move {
            run_fragment_merge_nway(
                cursors,
                k,
                mid_tx,
                ferrosa_common::ClusteringComparator::from_types(["blob"]),
            )
            .await
        });
        let (out_tx, mut out_rx) = mpsc::channel(1024);
        let capper =
            tokio::spawn(
                async move { apply_per_partition_row_limit(mid_rx, row_limit, out_tx).await },
            );
        let mut out = Vec::new();
        while let Some(item) = out_rx.recv().await {
            out.push(item.expect("capped nway merge produced an error"));
        }
        driver.await.unwrap();
        capper.await.unwrap();
        out
    }

    /// Capped (`LIMIT N` + PK-equality) multi-replica scans: the streaming
    /// per-partition row cap over the N-way merge must be byte-identical to
    /// `apply_row_limit` on the whole merged partition — for several `k` and
    /// `row_limit`, preserving static rows / partition headers, and never
    /// emitting more than `row_limit` rows for any partition.
    #[tokio::test]
    async fn nway_capped_per_partition_row_limit_equiv_whole_capped() {
        let mut keys = [dk(b"alpha"), dk(b"bravo"), dk(b"charlie")];
        keys.sort();

        // key0: 2-source overlap (wide). key1: s1 only. key2: s0 only, static row.
        let s0k0 = Partition {
            key: keys[0].clone(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: (0..40)
                .map(|c| trow(c, format!("a{c}").as_bytes(), 1000))
                .map(Arc::new)
                .collect(),
        };
        let s1k0 = Partition {
            key: keys[0].clone(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: (0..40)
                .filter(|c| c % 2 == 0)
                .map(|c| trow(c, format!("b{c}").as_bytes(), 2000))
                .map(Arc::new)
                .collect(),
        };
        let s1k1 = Partition {
            key: keys[1].clone(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: (0..15)
                .map(|c| trow(c, format!("d{c}").as_bytes(), 1500))
                .map(Arc::new)
                .collect(),
        };
        let s0k2 = Partition {
            key: keys[2].clone(),
            deletion: DeletionTime::LIVE,
            static_row: Some(Row {
                clustering: vec![],
                cells: vec![(0, ferrosa_common::CellValue::live(b"st".to_vec(), 9000))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::NONE,
            }),
            rows: (0..10)
                .map(|c| trow(c, format!("o{c}").as_bytes(), 1000))
                .map(Arc::new)
                .collect(),
        };

        let whole = {
            let mut r = vec![
                ferrosa_storage::merge::merge_partitions(
                    vec![s0k0.clone(), s1k0.clone()],
                    &ferrosa_common::ClusteringComparator::from_types(["blob"]),
                ),
                s1k1.clone(),
                s0k2.clone(),
            ];
            r.sort_by(|a, b| a.key.cmp(&b.key));
            r
        };
        let mut s0 = [s0k0, s0k2];
        s0.sort_by(|a, b| a.key.cmp(&b.key));
        let s1 = [s1k0, s1k1]; // keys[0] < keys[1]

        for k in [1usize, 3, 8] {
            for limit in [1usize, 5, 1000] {
                let reference: Vec<Partition> = whole
                    .iter()
                    .cloned()
                    .map(|p| apply_row_limit(p, limit))
                    .collect();
                let frag = |ps: &[Partition]| -> Vec<Partition> {
                    ps.iter().flat_map(|p| fragment_partition(p, k)).collect()
                };
                let capped = drive_merge_nway_capped(vec![frag(&s0), frag(&s1)], k, limit).await;
                let merged = flatten(capped);
                for p in &merged {
                    assert!(
                        p.rows.len() <= limit,
                        "capped partition has {} rows > limit {limit}",
                        p.rows.len()
                    );
                }
                assert_eq!(
                    merged, reference,
                    "capped N-way merge(k={k},limit={limit}) diverged from whole-then-cap"
                );
            }
        }
    }

    /// RF=cluster_size: local replica owns every partition, so
    /// CL=ONE / LOCAL_ONE needs zero remote replicas. QUORUM needs
    /// floor(RF/2)+1 total responses → that count minus 1 (local)
    /// is the remote count. ALL needs every remote.
    #[test]
    fn cl_remote_count_rf_equals_cluster() {
        // 3 nodes, RF=3, 2 remotes.
        assert_eq!(remote_count_for_cl(CL::One, 3, 3, 2), 0);
        assert_eq!(remote_count_for_cl(CL::LocalOne, 3, 3, 2), 0);
        assert_eq!(remote_count_for_cl(CL::Quorum, 3, 3, 2), 1);
        assert_eq!(remote_count_for_cl(CL::LocalQuorum, 3, 3, 2), 1);
        assert_eq!(remote_count_for_cl(CL::All, 3, 3, 2), 2);
        // 5 nodes, RF=5, 4 remotes.
        assert_eq!(remote_count_for_cl(CL::One, 5, 5, 4), 0);
        assert_eq!(remote_count_for_cl(CL::Quorum, 5, 5, 4), 2);
        assert_eq!(remote_count_for_cl(CL::All, 5, 5, 4), 4);
    }

    /// RF<cluster_size: we cannot prove the local node owns every
    /// token range, so we fall back to the full fan-out for
    /// correctness — under-reading would surface as missing
    /// partitions for whichever ranges the local node doesn't own.
    /// Replace with a token-aware query plan in a follow-up.
    #[test]
    fn cl_remote_count_rf_less_than_cluster_falls_back_to_full_fanout() {
        // 5 nodes, RF=3 — local may not own every range.
        assert_eq!(remote_count_for_cl(CL::One, 3, 5, 4), 4);
        assert_eq!(remote_count_for_cl(CL::Quorum, 3, 5, 4), 4);
        assert_eq!(remote_count_for_cl(CL::All, 3, 5, 4), 4);
    }

    /// The `..._limited_rows` (Vec-returning) coordinator MUST NOT accumulate
    /// every partition from every replica via the Vec-accumulating
    /// `consume_range_stream` before returning (that was the `O(result)` OOM,
    /// `t_ee98faa0` / `t_3fc6be3c`). It must drink the bounded, token-deduped
    /// N-way merge stream and collect only up to the caller's own `limit`.
    #[test]
    fn coordinate_streaming_limited_rows_does_not_accumulate_via_consume_range_stream() {
        let source = include_str!("range_read_stream.rs");
        let raw_body = source
            .split("pub async fn coordinate_range_read_stream_limited_rows")
            .nth(1)
            .and_then(|rest| rest.split("#[cfg(test)]").next())
            .expect("streaming coordinator body must be present");
        // Strip `//` line comments so a doc/inline comment that *names* the old
        // anti-pattern (to explain what was removed) does not trip the CODE
        // invariants below.
        let body: String = raw_body
            .lines()
            .map(|l| match l.find("//") {
                Some(i) => &l[..i],
                None => l,
            })
            .collect::<Vec<_>>()
            .join("\n");
        let body = body.as_str();

        assert!(
            !body.contains("consume_range_stream("),
            "the limited-rows coordinator must NOT call the Vec-accumulating consume_range_stream \
             (that accumulates O(result) partitions before returning): {body}"
        );
        assert!(
            !body.contains("all_partitions.extend"),
            "the limited-rows coordinator must NOT accumulate local + remote partitions in a Vec \
             before returning — it must stream through the bounded merge: {body}"
        );
        assert!(
            body.contains("coordinate_range_read_stream_all_with_projection"),
            "the limited-rows coordinator must route through the bounded, token-deduped N-way \
             merge stream, then collect at most `limit` partitions: {body}"
        );
        assert!(
            body.contains("stream.next().await"),
            "the limited-rows coordinator must pull the merge stream one partition at a time \
             (bounded resident set), not materialize it: {body}"
        );
    }

    #[test]
    fn unbounded_streaming_range_read_boundary_must_not_return_vec() {
        let source = include_str!("range_read_stream.rs");
        let body = source
            .split("async fn coordinate_range_read_stream_all_with_projection")
            .nth(1)
            .and_then(|rest| {
                rest.split("pub async fn coordinate_range_read_stream_limited_rows")
                    .next()
            })
            .expect("unbounded streaming range-read implementation body must be present");

        assert!(
            !body.contains("Result<Vec<Partition>>"),
            "unbounded streaming range reads must expose a partition stream, not materialize Vec<Partition>"
        );
        assert!(
            !body.contains("let mut all_partitions"),
            "unbounded streaming range reads must not accumulate local and remote partitions before returning"
        );
        assert!(
            body.contains("run_fragment_merge_nway")
                || body.contains("merge_local_and_remotes_fragmented"),
            "multi-replica unbounded scans must stream through the token-aware N-way fragment merge, not materialize"
        );
        assert!(
            body.contains("apply_per_partition_row_limit"),
            "capped (row_limit>0) multi-replica scans must stream a per-partition row cap over the N-way merge (no longer a loud refusal)"
        );
    }
}

#[cfg(test)]
#[path = "range_read_verification_tests.rs"]
mod verification_tests;

#[cfg(test)]
#[path = "replica_order_compat_tests.rs"]
mod replica_order_compat_tests;

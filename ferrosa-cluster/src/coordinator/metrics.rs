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

use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

use ferrosa_common::read_scope::ReadRefusal;
use ferrosa_storage::InlineWriteRefusal;

static LOCAL_WRITES_INLINE: AtomicU64 = AtomicU64::new(0);
static LOCAL_WRITE_HANDOFFS_SYNC: AtomicU64 = AtomicU64::new(0);
static LOCAL_WRITE_HANDOFFS_OBSERVERS: AtomicU64 = AtomicU64::new(0);
static LOCAL_WRITE_HANDOFFS_SEGMENT_FULL: AtomicU64 = AtomicU64::new(0);
static LOCAL_WRITE_ATTEMPTS: AtomicU64 = AtomicU64::new(0);
static REMOTE_WRITE_ATTEMPTS: AtomicU64 = AtomicU64::new(0);
static LOCAL_WRITE_ACKS: AtomicU64 = AtomicU64::new(0);
static REMOTE_WRITE_ACKS: AtomicU64 = AtomicU64::new(0);
static LOCAL_WRITE_FAILURES: AtomicU64 = AtomicU64::new(0);
static REMOTE_WRITE_FAILURES: AtomicU64 = AtomicU64::new(0);
static POST_QUORUM_REMOTE_ACKS: AtomicU64 = AtomicU64::new(0);
static POST_QUORUM_REMOTE_FAILURES: AtomicU64 = AtomicU64::new(0);
static POST_QUORUM_DRAINER_OVERFLOW: AtomicU64 = AtomicU64::new(0);
static REPLICA_WRITE_LOST: AtomicU64 = AtomicU64::new(0);
static HINTS_STORED: AtomicU64 = AtomicU64::new(0);
static HINTS_REJECTED: AtomicU64 = AtomicU64::new(0);
static HINTS_DISCARDED_DROPPED_TABLE: AtomicU64 = AtomicU64::new(0);
static INBOUND_MUTATION_FORWARDS: AtomicU64 = AtomicU64::new(0);
static INBOUND_MUTATION_ROWS: AtomicU64 = AtomicU64::new(0);
static INBOUND_MUTATION_FAILURES: AtomicU64 = AtomicU64::new(0);
static WRITE_ADMISSION_IN_FLIGHT: AtomicI64 = AtomicI64::new(0);
static WRITE_ADMISSION_IN_FLIGHT_MAX: AtomicI64 = AtomicI64::new(0);
static POST_QUORUM_DRAINS_IN_FLIGHT: AtomicI64 = AtomicI64::new(0);
static POST_QUORUM_DRAINS_IN_FLIGHT_MAX: AtomicI64 = AtomicI64::new(0);
static POST_QUORUM_DRAIN_BUDGET_EXHAUSTED: AtomicU64 = AtomicU64::new(0);
static ANTI_ENTROPY_REPAIRS_REQUESTED: AtomicU64 = AtomicU64::new(0);

fn update_max_i64(target: &AtomicI64, value: i64) {
    let mut current = target.load(Ordering::Relaxed);
    while value > current {
        match target.compare_exchange_weak(current, value, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(next) => current = next,
        }
    }
}

pub fn inc_replica_write_attempt(local: bool) {
    if local {
        LOCAL_WRITE_ATTEMPTS.fetch_add(1, Ordering::Relaxed);
    } else {
        REMOTE_WRITE_ATTEMPTS.fetch_add(1, Ordering::Relaxed);
    }
}

pub fn inc_replica_write_ack(local: bool) {
    if local {
        LOCAL_WRITE_ACKS.fetch_add(1, Ordering::Relaxed);
    } else {
        REMOTE_WRITE_ACKS.fetch_add(1, Ordering::Relaxed);
    }
}

pub fn inc_replica_write_failure(local: bool) {
    if local {
        LOCAL_WRITE_FAILURES.fetch_add(1, Ordering::Relaxed);
    } else {
        REMOTE_WRITE_FAILURES.fetch_add(1, Ordering::Relaxed);
    }
}

/// The coordinator's own replica write ran inline on the async task.
pub fn inc_local_write_inline() {
    LOCAL_WRITES_INLINE.fetch_add(1, Ordering::Relaxed);
}

fn local_write_handoff_counter(reason: InlineWriteRefusal) -> &'static AtomicU64 {
    match reason {
        InlineWriteRefusal::SyncWaitsForFsync => &LOCAL_WRITE_HANDOFFS_SYNC,
        InlineWriteRefusal::TableHasObservers => &LOCAL_WRITE_HANDOFFS_OBSERVERS,
        InlineWriteRefusal::CommitLogSegmentFull => &LOCAL_WRITE_HANDOFFS_SEGMENT_FULL,
    }
}

/// The coordinator's own replica write was handed to a blocking thread
/// because finishing it inline could wait on the disk.
pub fn inc_local_write_handoff(reason: InlineWriteRefusal) {
    local_write_handoff_counter(reason).fetch_add(1, Ordering::Relaxed);
}

fn render_local_write_paths() -> String {
    let mut out = format!(
        "# HELP ferrosa_coordinator_local_write_inline_total Local replica writes run inline on the coordinator task.\n\
         # TYPE ferrosa_coordinator_local_write_inline_total counter\n\
         ferrosa_coordinator_local_write_inline_total {}\n\
         # HELP ferrosa_coordinator_local_write_handoffs_total Local replica writes handed to a blocking thread, by reason.\n\
         # TYPE ferrosa_coordinator_local_write_handoffs_total counter\n",
        LOCAL_WRITES_INLINE.load(Ordering::Relaxed),
    );
    for reason in InlineWriteRefusal::ALL {
        out.push_str(&format!(
            "ferrosa_coordinator_local_write_handoffs_total{{reason=\"{}\"}} {}\n",
            reason.name(),
            local_write_handoff_counter(reason).load(Ordering::Relaxed),
        ));
    }
    out
}

pub fn inc_post_quorum_remote_ack() {
    POST_QUORUM_REMOTE_ACKS.fetch_add(1, Ordering::Relaxed);
}

pub fn inc_post_quorum_remote_failure() {
    POST_QUORUM_REMOTE_FAILURES.fetch_add(1, Ordering::Relaxed);
}

/// A post-quorum drain job could not be queued to a drainer shard (queue full
/// or shard ended) and ran on a task of its own instead.
pub fn inc_post_quorum_drainer_overflow() {
    POST_QUORUM_DRAINER_OVERFLOW.fetch_add(1, Ordering::Relaxed);
}

/// Process-wide count of post-quorum drain jobs that overflowed to a task.
pub fn post_quorum_drainer_overflow_total() -> u64 {
    POST_QUORUM_DRAINER_OVERFLOW.load(Ordering::Relaxed)
}

/// A replica write (or a post-quorum drain job) panicked or could not be
/// driven, so its outcome is unknown and no hint can be decided for it.
pub fn inc_replica_write_lost() {
    REPLICA_WRITE_LOST.fetch_add(1, Ordering::Relaxed);
}

pub fn inc_hint_stored(count: usize) {
    HINTS_STORED.fetch_add(count as u64, Ordering::Relaxed);
}

pub fn inc_hint_rejected() {
    HINTS_REJECTED.fetch_add(1, Ordering::Relaxed);
}

/// A stored hint was discarded at delivery: its table has been dropped.
pub fn inc_hint_discarded_dropped_table() {
    HINTS_DISCARDED_DROPPED_TABLE.fetch_add(1, Ordering::Relaxed);
}

pub fn inc_inbound_mutation_forward(rows: usize) {
    INBOUND_MUTATION_FORWARDS.fetch_add(1, Ordering::Relaxed);
    INBOUND_MUTATION_ROWS.fetch_add(rows as u64, Ordering::Relaxed);
}

pub fn inc_inbound_mutation_failure() {
    INBOUND_MUTATION_FAILURES.fetch_add(1, Ordering::Relaxed);
}

pub fn inc_write_admission_in_flight() {
    let current = WRITE_ADMISSION_IN_FLIGHT.fetch_add(1, Ordering::Relaxed) + 1;
    update_max_i64(&WRITE_ADMISSION_IN_FLIGHT_MAX, current);
}

pub fn dec_write_admission_in_flight() {
    WRITE_ADMISSION_IN_FLIGHT.fetch_sub(1, Ordering::Relaxed);
}

pub fn inc_post_quorum_drains_in_flight() {
    let current = POST_QUORUM_DRAINS_IN_FLIGHT.fetch_add(1, Ordering::Relaxed) + 1;
    update_max_i64(&POST_QUORUM_DRAINS_IN_FLIGHT_MAX, current);
}

pub fn dec_post_quorum_drains_in_flight() {
    POST_QUORUM_DRAINS_IN_FLIGHT.fetch_sub(1, Ordering::Relaxed);
}

/// A post-quorum drain found its own budget full and kept the client's
/// admission permit instead, so admission backpressure covers it. Returns the
/// new process-wide total.
pub fn inc_post_quorum_drain_budget_exhausted() -> u64 {
    POST_QUORUM_DRAIN_BUDGET_EXHAUSTED.fetch_add(1, Ordering::Relaxed) + 1
}

/// Record that the read coordinator requested one async anti-entropy repair
/// after serving a read from a healthy replica because a local SSTable was
/// corrupt. Returns the new total (process-wide). Non-zero in CI steady state
/// should alert: it means real SSTable corruption was observed and self-healed.
pub fn inc_anti_entropy_repair_requested() -> u64 {
    ANTI_ENTROPY_REPAIRS_REQUESTED.fetch_add(1, Ordering::Relaxed) + 1
}

/// Process-wide count of async anti-entropy repairs the read coordinator has
/// requested after serving around a corrupt local SSTable.
pub fn anti_entropy_repairs_requested_total() -> u64 {
    ANTI_ENTROPY_REPAIRS_REQUESTED.load(Ordering::Relaxed)
}

static LOCAL_READS_INLINE: AtomicU64 = AtomicU64::new(0);
/// One counter per [`ReadRefusal`], in the order of [`ReadRefusal::ALL`].
static LOCAL_READ_HANDOFFS: [AtomicU64; ReadRefusal::ALL.len()] =
    [const { AtomicU64::new(0) }; ReadRefusal::ALL.len()];

/// The coordinator's own replica read ran inline on the async task: every
/// block it needed was already in memory.
pub fn inc_local_read_inline() {
    LOCAL_READS_INLINE.fetch_add(1, Ordering::Relaxed);
}

/// Local replica reads that ran inline so far.
pub fn local_reads_inline_total() -> u64 {
    LOCAL_READS_INLINE.load(Ordering::Relaxed)
}

fn local_read_handoff_counter(reason: ReadRefusal) -> &'static AtomicU64 {
    let index = ReadRefusal::ALL
        .iter()
        .position(|candidate| *candidate == reason)
        .expect("ReadRefusal::ALL lists every reason");
    &LOCAL_READ_HANDOFFS[index]
}

/// The coordinator's own replica read was handed to a blocking thread because
/// finishing it inline could wait (on the disk, a lock or object storage), or
/// would exceed the inline work budget.
pub fn inc_local_read_handoff(reason: ReadRefusal) {
    local_read_handoff_counter(reason).fetch_add(1, Ordering::Relaxed);
}

/// Local replica reads handed to a blocking thread for `reason` so far.
pub fn local_read_handoffs_total(reason: ReadRefusal) -> u64 {
    local_read_handoff_counter(reason).load(Ordering::Relaxed)
}

/// One counter per [`ReadRefusal`]: CPU-pool reads that then needed I/O.
static LOCAL_READ_CPU_TO_IO: [AtomicU64; ReadRefusal::ALL.len()] =
    [const { AtomicU64::new(0) }; ReadRefusal::ALL.len()];

/// A read handed to the CPU pool refused again for `reason` (an I/O reason)
/// and moved to the I/O pool.
pub fn inc_local_read_cpu_to_io(reason: ReadRefusal) {
    let index = ReadRefusal::ALL
        .iter()
        .position(|candidate| *candidate == reason)
        .expect("ReadRefusal::ALL lists every reason");
    LOCAL_READ_CPU_TO_IO[index].fetch_add(1, Ordering::Relaxed);
}

/// CPU-pool reads moved to the I/O pool for `reason` so far.
pub fn local_read_cpu_to_io_total(reason: ReadRefusal) -> u64 {
    let index = ReadRefusal::ALL
        .iter()
        .position(|candidate| *candidate == reason)
        .expect("ReadRefusal::ALL lists every reason");
    LOCAL_READ_CPU_TO_IO[index].load(Ordering::Relaxed)
}

static ANN_PARTITION_FALLBACK: AtomicU64 = AtomicU64::new(0);

/// A bounded ANN query needed the full partition ranking path.
pub fn inc_ann_partition_fallback() {
    ANN_PARTITION_FALLBACK.fetch_add(1, Ordering::Relaxed);
}

fn render_local_read_paths() -> String {
    let mut out = format!(
        "# HELP ferrosa_coordinator_local_read_inline_total Local replica point reads run inline on the coordinator task.\n\
         # TYPE ferrosa_coordinator_local_read_inline_total counter\n\
         ferrosa_coordinator_local_read_inline_total {}\n\
         # HELP ferrosa_coordinator_local_read_handoffs_total Local replica point reads handed to a blocking thread, by reason.\n\
         # TYPE ferrosa_coordinator_local_read_handoffs_total counter\n",
        local_reads_inline_total(),
    );
    out.push_str(&format!(
        "# HELP ferrosa_ann_partition_fallback_total Scoped ANN queries requiring paged partition ranking.\n\
         # TYPE ferrosa_ann_partition_fallback_total counter\n\
         ferrosa_ann_partition_fallback_total {}\n",
        ANN_PARTITION_FALLBACK.load(Ordering::Relaxed)
    ));
    for reason in ReadRefusal::ALL {
        out.push_str(&format!(
            "ferrosa_coordinator_local_read_handoffs_total{{reason=\"{}\"}} {}\n",
            reason.name(),
            local_read_handoffs_total(reason),
        ));
    }
    out.push_str(
        "# HELP ferrosa_coordinator_local_read_cpu_to_io_total Reads handed to the CPU pool that then needed I/O and moved to the I/O pool, by reason.\n\
         # TYPE ferrosa_coordinator_local_read_cpu_to_io_total counter\n",
    );
    for reason in ReadRefusal::ALL.into_iter().filter(|r| r.needs_io()) {
        out.push_str(&format!(
            "ferrosa_coordinator_local_read_cpu_to_io_total{{reason=\"{}\"}} {}\n",
            reason.name(),
            local_read_cpu_to_io_total(reason),
        ));
    }
    out.push_str(&format!(
        "# HELP ferrosa_read_scope_violations_total Blocking work reached inside a resident-only read; non-zero means a runtime worker waited.\n\
         # TYPE ferrosa_read_scope_violations_total counter\n\
         ferrosa_read_scope_violations_total {}\n",
        ferrosa_common::read_scope::violations_total(),
    ));
    out
}

pub fn render_prometheus() -> String {
    let mut out = render_replica_write_counters();
    out.push_str(&render_local_write_paths());
    out.push_str(&render_local_read_paths());
    out.push_str(&super::ann_metrics::render());
    out.push_str(&crate::row_layout::render_prometheus());
    out
}

fn render_replica_write_counters() -> String {
    format!(
        "# HELP ferrosa_coordinator_replica_write_attempts_total Replica write attempts by this coordinator.\n\
         # TYPE ferrosa_coordinator_replica_write_attempts_total counter\n\
         ferrosa_coordinator_replica_write_attempts_total{{target=\"local\"}} {}\n\
         ferrosa_coordinator_replica_write_attempts_total{{target=\"remote\"}} {}\n\
         # HELP ferrosa_coordinator_replica_write_acks_total Successful replica write acknowledgements observed by this coordinator.\n\
         # TYPE ferrosa_coordinator_replica_write_acks_total counter\n\
         ferrosa_coordinator_replica_write_acks_total{{target=\"local\"}} {}\n\
         ferrosa_coordinator_replica_write_acks_total{{target=\"remote\"}} {}\n\
         # HELP ferrosa_coordinator_replica_write_failures_total Failed replica writes observed by this coordinator.\n\
         # TYPE ferrosa_coordinator_replica_write_failures_total counter\n\
         ferrosa_coordinator_replica_write_failures_total{{target=\"local\"}} {}\n\
         ferrosa_coordinator_replica_write_failures_total{{target=\"remote\"}} {}\n\
         # HELP ferrosa_coordinator_post_quorum_remote_acks_total Remote write ACKs observed after client-visible quorum was satisfied.\n\
         # TYPE ferrosa_coordinator_post_quorum_remote_acks_total counter\n\
         ferrosa_coordinator_post_quorum_remote_acks_total {}\n\
         # HELP ferrosa_coordinator_post_quorum_remote_failures_total Remote write failures observed after client-visible quorum was satisfied.\n\
         # TYPE ferrosa_coordinator_post_quorum_remote_failures_total counter\n\
         ferrosa_coordinator_post_quorum_remote_failures_total {}\n\
         # HELP ferrosa_coordinator_post_quorum_drainer_overflow_total Post-quorum drain jobs that ran on a task of their own because the drainer queue was full or its shard had ended.\n\
         # TYPE ferrosa_coordinator_post_quorum_drainer_overflow_total counter\n\
         ferrosa_coordinator_post_quorum_drainer_overflow_total {}\n\
         # HELP ferrosa_coordinator_replica_write_lost_total Replica writes whose outcome is unknown (panic, or no runtime to drive them); no hint is possible.\n\
         # TYPE ferrosa_coordinator_replica_write_lost_total counter\n\
         ferrosa_coordinator_replica_write_lost_total {}\n\
         # HELP ferrosa_coordinator_hints_stored_total Hints successfully written by coordinators.\n\
         # TYPE ferrosa_coordinator_hints_stored_total counter\n\
         ferrosa_coordinator_hints_stored_total {}\n\
         # HELP ferrosa_coordinator_hints_rejected_total Hint writes rejected by bounded hint backpressure.\n\
         # TYPE ferrosa_coordinator_hints_rejected_total counter\n\
         ferrosa_coordinator_hints_rejected_total {}\n\
         # HELP ferrosa_coordinator_hints_discarded_dropped_table_total Stored hints discarded at delivery because their table was dropped.\n\
         # TYPE ferrosa_coordinator_hints_discarded_dropped_table_total counter\n\
         ferrosa_coordinator_hints_discarded_dropped_table_total {}\n\
         # HELP ferrosa_coordinator_inbound_mutation_forwards_total MutationForward RPCs applied on this node.\n\
         # TYPE ferrosa_coordinator_inbound_mutation_forwards_total counter\n\
         ferrosa_coordinator_inbound_mutation_forwards_total {}\n\
         # HELP ferrosa_coordinator_inbound_mutation_rows_total MutationForward rows applied on this node.\n\
         # TYPE ferrosa_coordinator_inbound_mutation_rows_total counter\n\
         ferrosa_coordinator_inbound_mutation_rows_total {}\n\
         # HELP ferrosa_coordinator_inbound_mutation_failures_total MutationForward writes that failed on this node.\n\
         # TYPE ferrosa_coordinator_inbound_mutation_failures_total counter\n\
         ferrosa_coordinator_inbound_mutation_failures_total {}\n\
         # HELP ferrosa_coordinator_write_admission_in_flight Client-visible writes holding coordinator admission permits; a post-quorum drain holds one only when the drain budget is full.\n\
         # TYPE ferrosa_coordinator_write_admission_in_flight gauge\n\
         ferrosa_coordinator_write_admission_in_flight {}\n\
         # HELP ferrosa_coordinator_write_admission_in_flight_max Maximum writes holding coordinator admission permits since process start.\n\
         # TYPE ferrosa_coordinator_write_admission_in_flight_max gauge\n\
         ferrosa_coordinator_write_admission_in_flight_max {}\n\
         # HELP ferrosa_coordinator_post_quorum_drains_in_flight Writes whose client was answered and whose remaining replicas are still being driven, holding a drain permit.\n\
         # TYPE ferrosa_coordinator_post_quorum_drains_in_flight gauge\n\
         ferrosa_coordinator_post_quorum_drains_in_flight {}\n\
         # HELP ferrosa_coordinator_post_quorum_drains_in_flight_max Maximum post-quorum drains holding a drain permit since process start.\n\
         # TYPE ferrosa_coordinator_post_quorum_drains_in_flight_max gauge\n\
         ferrosa_coordinator_post_quorum_drains_in_flight_max {}\n\
         # HELP ferrosa_coordinator_post_quorum_drain_budget_exhausted_total Post-quorum drains that found the drain budget full and kept the client admission permit.\n\
         # TYPE ferrosa_coordinator_post_quorum_drain_budget_exhausted_total counter\n\
         ferrosa_coordinator_post_quorum_drain_budget_exhausted_total {}\n\
         # HELP ferrosa_coordinator_anti_entropy_repairs_requested_total Async anti-entropy repairs requested after serving a read around a corrupt local SSTable.\n\
         # TYPE ferrosa_coordinator_anti_entropy_repairs_requested_total counter\n\
         ferrosa_coordinator_anti_entropy_repairs_requested_total {}\n",
        LOCAL_WRITE_ATTEMPTS.load(Ordering::Relaxed),
        REMOTE_WRITE_ATTEMPTS.load(Ordering::Relaxed),
        LOCAL_WRITE_ACKS.load(Ordering::Relaxed),
        REMOTE_WRITE_ACKS.load(Ordering::Relaxed),
        LOCAL_WRITE_FAILURES.load(Ordering::Relaxed),
        REMOTE_WRITE_FAILURES.load(Ordering::Relaxed),
        POST_QUORUM_REMOTE_ACKS.load(Ordering::Relaxed),
        POST_QUORUM_REMOTE_FAILURES.load(Ordering::Relaxed),
        POST_QUORUM_DRAINER_OVERFLOW.load(Ordering::Relaxed),
        REPLICA_WRITE_LOST.load(Ordering::Relaxed),
        HINTS_STORED.load(Ordering::Relaxed),
        HINTS_REJECTED.load(Ordering::Relaxed),
        HINTS_DISCARDED_DROPPED_TABLE.load(Ordering::Relaxed),
        INBOUND_MUTATION_FORWARDS.load(Ordering::Relaxed),
        INBOUND_MUTATION_ROWS.load(Ordering::Relaxed),
        INBOUND_MUTATION_FAILURES.load(Ordering::Relaxed),
        WRITE_ADMISSION_IN_FLIGHT.load(Ordering::Relaxed),
        WRITE_ADMISSION_IN_FLIGHT_MAX.load(Ordering::Relaxed),
        POST_QUORUM_DRAINS_IN_FLIGHT.load(Ordering::Relaxed),
        POST_QUORUM_DRAINS_IN_FLIGHT_MAX.load(Ordering::Relaxed),
        POST_QUORUM_DRAIN_BUDGET_EXHAUSTED.load(Ordering::Relaxed),
        ANTI_ENTROPY_REPAIRS_REQUESTED.load(Ordering::Relaxed),
    )
}

/// Prometheus-compatible counters for inline read repair.
pub struct ReadRepairMetrics {
    pub read_repairs_attempted: AtomicI64,
    pub read_repairs_succeeded: AtomicI64,
    pub read_repairs_failed: AtomicI64,
}

impl ReadRepairMetrics {
    pub fn new() -> Self {
        Self {
            read_repairs_attempted: AtomicI64::new(0),
            read_repairs_succeeded: AtomicI64::new(0),
            read_repairs_failed: AtomicI64::new(0),
        }
    }

    pub fn inc_attempted(&self) {
        self.read_repairs_attempted.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_succeeded(&self) {
        self.read_repairs_succeeded.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_failed(&self) {
        self.read_repairs_failed.fetch_add(1, Ordering::Relaxed);
    }

    /// Renders metrics in Prometheus exposition text format.
    pub fn to_prometheus_text(&self) -> String {
        format!(
            "# HELP ferrosa_read_repairs_attempted_total Read repair attempts\n\
             # TYPE ferrosa_read_repairs_attempted_total counter\n\
             ferrosa_read_repairs_attempted_total {}\n\
             # HELP ferrosa_read_repairs_succeeded_total Successful read repairs\n\
             # TYPE ferrosa_read_repairs_succeeded_total counter\n\
             ferrosa_read_repairs_succeeded_total {}\n\
             # HELP ferrosa_read_repairs_failed_total Failed read repairs\n\
             # TYPE ferrosa_read_repairs_failed_total counter\n\
             ferrosa_read_repairs_failed_total {}\n",
            self.read_repairs_attempted.load(Ordering::Relaxed),
            self.read_repairs_succeeded.load(Ordering::Relaxed),
            self.read_repairs_failed.load(Ordering::Relaxed),
        )
    }
}

impl Default for ReadRepairMetrics {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ann_fallback_is_exported() {
        let before = ANN_PARTITION_FALLBACK.load(Ordering::Relaxed);
        inc_ann_partition_fallback();
        let value = render_prometheus()
            .lines()
            .find_map(|l| {
                l.strip_prefix("ferrosa_ann_partition_fallback_total ")
                    .and_then(|v| v.parse::<u64>().ok())
            })
            .unwrap();
        assert!(value > before);
    }

    #[test]
    fn metrics_increment_and_render() {
        let m = ReadRepairMetrics::new();
        m.inc_attempted();
        m.inc_attempted();
        m.inc_succeeded();
        m.inc_failed();

        let text = m.to_prometheus_text();
        assert!(text.contains("ferrosa_read_repairs_attempted_total 2"));
        assert!(text.contains("ferrosa_read_repairs_succeeded_total 1"));
        assert!(text.contains("ferrosa_read_repairs_failed_total 1"));
    }

    #[test]
    fn metrics_default_zero() {
        let m = ReadRepairMetrics::new();
        let text = m.to_prometheus_text();
        assert!(text.contains("ferrosa_read_repairs_attempted_total 0"));
        assert!(text.contains("ferrosa_read_repairs_succeeded_total 0"));
        assert!(text.contains("ferrosa_read_repairs_failed_total 0"));
    }

    #[test]
    fn metrics_thread_safe() {
        use std::sync::Arc;
        let m = Arc::new(ReadRepairMetrics::new());
        let handles: Vec<_> = (0..10)
            .map(|_| {
                let m = Arc::clone(&m);
                std::thread::spawn(move || {
                    for _ in 0..100 {
                        m.inc_attempted();
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(m.read_repairs_attempted.load(Ordering::Relaxed), 1000);
    }
}

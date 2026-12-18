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

use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use crate::codec::{Lane, MsgType};
use crate::rpc::client::orphan_response_count;
use crate::rpc::error_reply::RemoteFailureKind;

const LANES: [Lane; 3] = [Lane::Raft, Lane::Data, Lane::Bulk];
const DEFAULT_DATA_LANE_MAX_IN_FLIGHT: usize = 256;

static RPC_REQUESTS: [AtomicU64; 3] = [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)];
static RPC_TIMEOUTS: [AtomicU64; 3] = [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)];
static RPC_IN_FLIGHT: [AtomicI64; 3] = [AtomicI64::new(0), AtomicI64::new(0), AtomicI64::new(0)];
static RPC_IN_FLIGHT_MAX: [AtomicI64; 3] =
    [AtomicI64::new(0), AtomicI64::new(0), AtomicI64::new(0)];
static LANE_QUEUE_WAITS_NS: [AtomicU64; 3] =
    [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)];
static LANE_QUEUE_WAIT_MAX_NS: [AtomicU64; 3] =
    [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)];
static LANE_ENQUEUES: [AtomicU64; 3] = [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)];
static LANE_QUEUE_DEPTH_MAX: [AtomicUsize; 3] = [
    AtomicUsize::new(0),
    AtomicUsize::new(0),
    AtomicUsize::new(0),
];
static LANE_QUEUE_CAPACITY: [AtomicUsize; 3] = [
    AtomicUsize::new(0),
    AtomicUsize::new(0),
    AtomicUsize::new(0),
];
static LANE_STREAM_WAITS_NS: [AtomicU64; 3] =
    [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)];
static LANE_STREAM_WAIT_MAX_NS: [AtomicU64; 3] =
    [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)];
static LANE_STREAM_CAPACITY: [AtomicUsize; 3] = [
    AtomicUsize::new(0),
    AtomicUsize::new(0),
    AtomicUsize::new(0),
];
static LANE_PENDING_STREAM_DEPTH: [AtomicUsize; 3] = [
    AtomicUsize::new(0),
    AtomicUsize::new(0),
    AtomicUsize::new(0),
];
static LANE_PENDING_STREAM_DEPTH_MAX: [AtomicUsize; 3] = [
    AtomicUsize::new(0),
    AtomicUsize::new(0),
    AtomicUsize::new(0),
];
static DATA_LANE_REJECTED: AtomicU64 = AtomicU64::new(0);
static DATA_LANE_CAP_BLOCKED: AtomicU64 = AtomicU64::new(0);
static DATA_LANE_ACTIVE: AtomicUsize = AtomicUsize::new(0);
static DATA_LANE_ACTIVE_MAX: AtomicUsize = AtomicUsize::new(0);
static DATA_LANE_MAX_IN_FLIGHT: AtomicUsize = AtomicUsize::new(DEFAULT_DATA_LANE_MAX_IN_FLIGHT);
/// Inbound RPC handler panics, indexed by the request's `MsgType` wire byte.
static RPC_HANDLER_PANICS: [AtomicU64; 256] = [const { AtomicU64::new(0) }; 256];

/// Inbound RPC requests that got no response, by `RemoteFailureKind` code
/// (index 0 is unused; unknown codes never originate locally).
static RPC_HANDLER_FAILURES: [AtomicU64; 7] = [const { AtomicU64::new(0) }; 7];
const LOCAL_FAILURE_KINDS: [RemoteFailureKind; 6] = [
    RemoteFailureKind::HandlerPanicked,
    RemoteFailureKind::ResponseEncodeFailed,
    RemoteFailureKind::RequestDecodeFailed,
    RemoteFailureKind::ResponseTooLarge,
    RemoteFailureKind::HandlerFailed,
    RemoteFailureKind::NotReady,
];

/// Handler panics recorded for `msg_type` since process start.
pub fn rpc_handler_panics(msg_type: MsgType) -> u64 {
    RPC_HANDLER_PANICS[msg_type as usize].load(Ordering::Relaxed)
}

pub fn record_rpc_handler_panic(msg_type: MsgType) {
    RPC_HANDLER_PANICS[msg_type as usize].fetch_add(1, Ordering::Relaxed);
}

/// Count an inbound request that will get no response.
pub fn record_rpc_handler_failure(kind: RemoteFailureKind) {
    match RPC_HANDLER_FAILURES.get(usize::from(kind.code())) {
        Some(counter) => {
            counter.fetch_add(1, Ordering::Relaxed);
        }
        None => tracing::error!(%kind, "handler failure kind has no metric slot"),
    }
}

fn render_rpc_handler_failures(output: &mut String) {
    output.push_str("# HELP ferrosa_net_rpc_handler_panics_total Inbound internode RPC handlers that panicked, by request type.\n");
    output.push_str("# TYPE ferrosa_net_rpc_handler_panics_total counter\n");
    for (code, counter) in RPC_HANDLER_PANICS.iter().enumerate() {
        let count = counter.load(Ordering::Relaxed);
        if count == 0 {
            continue;
        }
        let label = u8::try_from(code)
            .ok()
            .and_then(|byte| MsgType::try_from(byte).ok())
            .map_or_else(|| format!("0x{code:02x}"), |t| format!("{t:?}"));
        output.push_str(&format!(
            "ferrosa_net_rpc_handler_panics_total{{msg_type=\"{label}\"}} {count}\n"
        ));
    }
    output.push_str("# HELP ferrosa_net_rpc_handler_failures_total Inbound internode RPC requests that got no response, by cause.\n");
    output.push_str("# TYPE ferrosa_net_rpc_handler_failures_total counter\n");
    for kind in LOCAL_FAILURE_KINDS {
        output.push_str(&format!(
            "ferrosa_net_rpc_handler_failures_total{{kind=\"{}\"}} {}\n",
            kind.as_str(),
            RPC_HANDLER_FAILURES[usize::from(kind.code())].load(Ordering::Relaxed)
        ));
    }
}

fn update_max_u64(target: &AtomicU64, value: u64) {
    let mut current = target.load(Ordering::Relaxed);
    while value > current {
        match target.compare_exchange_weak(current, value, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(next) => current = next,
        }
    }
}

fn update_max_usize(target: &AtomicUsize, value: usize) {
    let mut current = target.load(Ordering::Relaxed);
    while value > current {
        match target.compare_exchange_weak(current, value, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(next) => current = next,
        }
    }
}

fn update_max_i64(target: &AtomicI64, value: i64) {
    let mut current = target.load(Ordering::Relaxed);
    while value > current {
        match target.compare_exchange_weak(current, value, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(next) => current = next,
        }
    }
}

pub fn record_lane_queue_wait(lane: Lane, wait: Duration) {
    LANE_ENQUEUES[lane.index()].fetch_add(1, Ordering::Relaxed);
    let nanos = wait.as_nanos().min(u64::MAX as u128) as u64;
    LANE_QUEUE_WAITS_NS[lane.index()].fetch_add(nanos, Ordering::Relaxed);
    update_max_u64(&LANE_QUEUE_WAIT_MAX_NS[lane.index()], nanos);
}

pub fn observe_lane_queue(lane: Lane, depth: usize, capacity: usize) {
    let index = lane.index();
    LANE_QUEUE_CAPACITY[index].store(capacity, Ordering::Relaxed);
    update_max_usize(&LANE_QUEUE_DEPTH_MAX[index], depth);
}

pub fn record_lane_stream_wait(lane: Lane, wait: Duration, capacity: usize) {
    let index = lane.index();
    LANE_STREAM_CAPACITY[index].store(capacity, Ordering::Relaxed);
    let nanos = wait.as_nanos().min(u64::MAX as u128) as u64;
    LANE_STREAM_WAITS_NS[index].fetch_add(nanos, Ordering::Relaxed);
    update_max_u64(&LANE_STREAM_WAIT_MAX_NS[index], nanos);
}

pub fn observe_lane_pending_streams(lane: Lane, depth: usize) {
    let index = lane.index();
    LANE_PENDING_STREAM_DEPTH[index].store(depth, Ordering::Relaxed);
    update_max_usize(&LANE_PENDING_STREAM_DEPTH_MAX[index], depth);
}

pub fn try_start_rpc(lane: Lane, data_lane_max_in_flight: usize) -> bool {
    if lane == Lane::Data {
        let cap = data_lane_max_in_flight.max(1);
        DATA_LANE_MAX_IN_FLIGHT.store(cap, Ordering::Relaxed);
        let mut current = DATA_LANE_ACTIVE.load(Ordering::Relaxed);
        loop {
            if current >= cap {
                DATA_LANE_CAP_BLOCKED.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            match DATA_LANE_ACTIVE.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    update_max_usize(&DATA_LANE_ACTIVE_MAX, current + 1);
                    break;
                }
                Err(next) => current = next,
            }
        }
    }

    RPC_REQUESTS[lane.index()].fetch_add(1, Ordering::Relaxed);
    let in_flight = RPC_IN_FLIGHT[lane.index()].fetch_add(1, Ordering::Relaxed) + 1;
    update_max_i64(&RPC_IN_FLIGHT_MAX[lane.index()], in_flight);
    true
}

pub fn record_data_lane_rejected() {
    DATA_LANE_REJECTED.fetch_add(1, Ordering::Relaxed);
}

pub fn finish_rpc(lane: Lane) {
    RPC_IN_FLIGHT[lane.index()].fetch_sub(1, Ordering::Relaxed);
    if lane == Lane::Data {
        DATA_LANE_ACTIVE.fetch_sub(1, Ordering::Relaxed);
    }
}

pub fn record_rpc_timeout(lane: Lane) {
    RPC_TIMEOUTS[lane.index()].fetch_add(1, Ordering::Relaxed);
}

/// Queued requests discarded unsent because their caller had stopped waiting.
static LANE_ABANDONED_UNSENT: [AtomicU64; 3] =
    [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)];
/// Queued requests answered `Timeout` unsent because their whole deadline was
/// spent in the lane queue.
static LANE_EXPIRED_IN_QUEUE: [AtomicU64; 3] =
    [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)];

/// Requests that timed out before their frame could even be queued for the
/// connection's writer: the peer stopped draining the socket (t_0a6633c5).
static RPC_WRITE_STALLS: [AtomicU64; 3] = [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)];

pub fn record_write_stall(lane: Lane) {
    RPC_WRITE_STALLS[lane.index()].fetch_add(1, Ordering::Relaxed);
}

pub fn rpc_write_stalls(lane: Lane) -> u64 {
    RPC_WRITE_STALLS[lane.index()].load(Ordering::Relaxed)
}

pub fn record_lane_abandoned_unsent(lane: Lane) {
    LANE_ABANDONED_UNSENT[lane.index()].fetch_add(1, Ordering::Relaxed);
}

pub fn record_lane_expired_in_queue(lane: Lane) {
    LANE_EXPIRED_IN_QUEUE[lane.index()].fetch_add(1, Ordering::Relaxed);
}

pub fn lane_abandoned_unsent(lane: Lane) -> u64 {
    LANE_ABANDONED_UNSENT[lane.index()].load(Ordering::Relaxed)
}

pub fn lane_expired_in_queue(lane: Lane) -> u64 {
    LANE_EXPIRED_IN_QUEUE[lane.index()].load(Ordering::Relaxed)
}

pub fn render_prometheus() -> String {
    let mut output = String::new();
    output.push_str(
        "# HELP ferrosa_net_rpc_requests_total Internode RPC requests started by lane.\n",
    );
    output.push_str("# TYPE ferrosa_net_rpc_requests_total counter\n");
    output.push_str(
        "# HELP ferrosa_net_rpc_timeouts_total Internode RPC request timeouts by lane.\n",
    );
    output.push_str("# TYPE ferrosa_net_rpc_timeouts_total counter\n");
    output.push_str(
        "# HELP ferrosa_net_rpc_in_flight Internode RPC requests currently in flight by lane.\n",
    );
    output.push_str("# TYPE ferrosa_net_rpc_in_flight gauge\n");
    output.push_str(
        "# HELP ferrosa_net_rpc_in_flight_max Maximum observed internode RPC requests in flight by lane since process start.\n",
    );
    output.push_str("# TYPE ferrosa_net_rpc_in_flight_max gauge\n");
    output.push_str(
        "# HELP ferrosa_net_lane_enqueue_total Internode lane actor enqueue attempts by lane.\n",
    );
    output.push_str("# TYPE ferrosa_net_lane_enqueue_total counter\n");
    output.push_str("# HELP ferrosa_net_lane_queue_wait_seconds_total Total time callers waited for lane actor queue capacity.\n");
    output.push_str("# TYPE ferrosa_net_lane_queue_wait_seconds_total counter\n");
    output.push_str("# HELP ferrosa_net_lane_queue_wait_seconds_max Maximum observed time a caller waited for lane actor queue capacity.\n");
    output.push_str("# TYPE ferrosa_net_lane_queue_wait_seconds_max gauge\n");
    output.push_str("# HELP ferrosa_net_lane_queue_depth_max Maximum observed lane actor queue depth after enqueue by lane.\n");
    output.push_str("# TYPE ferrosa_net_lane_queue_depth_max gauge\n");
    output.push_str(
        "# HELP ferrosa_net_lane_queue_capacity Last observed lane actor queue capacity by lane.\n",
    );
    output.push_str("# TYPE ferrosa_net_lane_queue_capacity gauge\n");
    output.push_str("# HELP ferrosa_net_lane_stream_wait_seconds_total Total time from before queue reservation to successful RPC dispatch, including retries.\n");
    output.push_str("# TYPE ferrosa_net_lane_stream_wait_seconds_total counter\n");
    output.push_str("# HELP ferrosa_net_lane_stream_wait_seconds_max Maximum time from before queue reservation to successful RPC dispatch, including retries.\n");
    output.push_str("# TYPE ferrosa_net_lane_stream_wait_seconds_max gauge\n");
    output.push_str("# HELP ferrosa_net_lane_stream_capacity Configured max in-flight request/response RPCs per peer lane.\n");
    output.push_str("# TYPE ferrosa_net_lane_stream_capacity gauge\n");
    output.push_str("# HELP ferrosa_net_lane_pending_stream_depth Pending request/response RPCs waiting inside each lane actor.\n");
    output.push_str("# TYPE ferrosa_net_lane_pending_stream_depth gauge\n");
    output.push_str("# HELP ferrosa_net_lane_pending_stream_depth_max Maximum pending request/response RPCs observed inside each lane actor.\n");
    output.push_str("# TYPE ferrosa_net_lane_pending_stream_depth_max gauge\n");
    output.push_str("# HELP ferrosa_net_lane_abandoned_unsent_total Queued RPCs discarded unsent because the caller stopped waiting.\n");
    output.push_str("# TYPE ferrosa_net_lane_abandoned_unsent_total counter\n");
    output.push_str("# HELP ferrosa_net_lane_expired_in_queue_total Queued RPCs answered Timeout unsent because their deadline ran out in the lane queue.\n");
    output.push_str("# TYPE ferrosa_net_lane_expired_in_queue_total counter\n");
    output.push_str("# HELP ferrosa_net_rpc_write_stalls_total Internode RPCs that timed out before their frame was written because the peer stopped draining the connection.\n");
    output.push_str("# TYPE ferrosa_net_rpc_write_stalls_total counter\n");

    for lane in LANES {
        let label = lane.as_str();
        let index = lane.index();
        output.push_str(&format!(
            "ferrosa_net_rpc_requests_total{{lane=\"{label}\"}} {}\n",
            RPC_REQUESTS[index].load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "ferrosa_net_rpc_timeouts_total{{lane=\"{label}\"}} {}\n",
            RPC_TIMEOUTS[index].load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "ferrosa_net_rpc_in_flight{{lane=\"{label}\"}} {}\n",
            RPC_IN_FLIGHT[index].load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "ferrosa_net_rpc_in_flight_max{{lane=\"{label}\"}} {}\n",
            RPC_IN_FLIGHT_MAX[index].load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "ferrosa_net_lane_enqueue_total{{lane=\"{label}\"}} {}\n",
            LANE_ENQUEUES[index].load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "ferrosa_net_lane_queue_wait_seconds_total{{lane=\"{label}\"}} {:.9}\n",
            LANE_QUEUE_WAITS_NS[index].load(Ordering::Relaxed) as f64 / 1_000_000_000.0
        ));
        output.push_str(&format!(
            "ferrosa_net_lane_queue_wait_seconds_max{{lane=\"{label}\"}} {:.9}\n",
            LANE_QUEUE_WAIT_MAX_NS[index].load(Ordering::Relaxed) as f64 / 1_000_000_000.0
        ));
        output.push_str(&format!(
            "ferrosa_net_lane_queue_depth_max{{lane=\"{label}\"}} {}\n",
            LANE_QUEUE_DEPTH_MAX[index].load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "ferrosa_net_lane_queue_capacity{{lane=\"{label}\"}} {}\n",
            LANE_QUEUE_CAPACITY[index].load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "ferrosa_net_lane_stream_wait_seconds_total{{lane=\"{label}\"}} {:.9}\n",
            LANE_STREAM_WAITS_NS[index].load(Ordering::Relaxed) as f64 / 1_000_000_000.0
        ));
        output.push_str(&format!(
            "ferrosa_net_lane_stream_wait_seconds_max{{lane=\"{label}\"}} {:.9}\n",
            LANE_STREAM_WAIT_MAX_NS[index].load(Ordering::Relaxed) as f64 / 1_000_000_000.0
        ));
        output.push_str(&format!(
            "ferrosa_net_lane_stream_capacity{{lane=\"{label}\"}} {}\n",
            LANE_STREAM_CAPACITY[index].load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "ferrosa_net_lane_pending_stream_depth{{lane=\"{label}\"}} {}\n",
            LANE_PENDING_STREAM_DEPTH[index].load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "ferrosa_net_lane_pending_stream_depth_max{{lane=\"{label}\"}} {}\n",
            LANE_PENDING_STREAM_DEPTH_MAX[index].load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "ferrosa_net_lane_abandoned_unsent_total{{lane=\"{label}\"}} {}\n",
            LANE_ABANDONED_UNSENT[index].load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "ferrosa_net_lane_expired_in_queue_total{{lane=\"{label}\"}} {}\n",
            LANE_EXPIRED_IN_QUEUE[index].load(Ordering::Relaxed)
        ));
        output.push_str(&format!(
            "ferrosa_net_rpc_write_stalls_total{{lane=\"{label}\"}} {}\n",
            RPC_WRITE_STALLS[index].load(Ordering::Relaxed)
        ));
    }

    output.push_str("# HELP ferrosa_net_data_lane_rejected_total Data lane RPCs rejected by local backpressure.\n");
    output.push_str("# TYPE ferrosa_net_data_lane_rejected_total counter\n");
    output.push_str(&format!(
        "ferrosa_net_data_lane_rejected_total {}\n",
        DATA_LANE_REJECTED.load(Ordering::Relaxed)
    ));
    output.push_str("# HELP ferrosa_net_data_lane_cap_blocked_total Data lane dispatch attempts delayed by the process-wide in-flight cap.\n");
    output.push_str("# TYPE ferrosa_net_data_lane_cap_blocked_total counter\n");
    output.push_str(&format!(
        "ferrosa_net_data_lane_cap_blocked_total {}\n",
        DATA_LANE_CAP_BLOCKED.load(Ordering::Relaxed)
    ));
    output.push_str("# HELP ferrosa_net_data_lane_max_in_flight Configured process-wide data lane in-flight cap.\n");
    output.push_str("# TYPE ferrosa_net_data_lane_max_in_flight gauge\n");
    output.push_str(&format!(
        "ferrosa_net_data_lane_max_in_flight {}\n",
        DATA_LANE_MAX_IN_FLIGHT.load(Ordering::Relaxed)
    ));
    output.push_str(
        "# HELP ferrosa_net_data_lane_active Process-wide data lane RPCs currently dispatched.\n",
    );
    output.push_str("# TYPE ferrosa_net_data_lane_active gauge\n");
    output.push_str(&format!(
        "ferrosa_net_data_lane_active {}\n",
        DATA_LANE_ACTIVE.load(Ordering::Relaxed)
    ));
    output.push_str("# HELP ferrosa_net_data_lane_active_max Maximum observed process-wide data lane RPCs dispatched since process start.\n");
    output.push_str("# TYPE ferrosa_net_data_lane_active_max gauge\n");
    output.push_str(&format!(
        "ferrosa_net_data_lane_active_max {}\n",
        DATA_LANE_ACTIVE_MAX.load(Ordering::Relaxed)
    ));
    output.push_str("# HELP ferrosa_net_rpc_orphan_responses_total RPC responses received after caller timeout or cancellation.\n");
    output.push_str("# TYPE ferrosa_net_rpc_orphan_responses_total counter\n");
    output.push_str(&format!(
        "ferrosa_net_rpc_orphan_responses_total {}\n",
        orphan_response_count()
    ));
    render_rpc_handler_failures(&mut output);

    output
}

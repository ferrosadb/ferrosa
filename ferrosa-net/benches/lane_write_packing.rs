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

//! Socket writes per frame on the internode data lane.
//!
//! Drives the real lane actor and RPC client over an in-memory socket whose
//! writes are counted (`ferrosa_net::bench_support`). N senders run at once,
//! each sending ~250-byte `MutationForward` frames (44-byte v1 header + 206-byte
//! body, the size of a replica write) and waiting for the ack before sending
//! the next, like N client connections each with one write outstanding.
//!
//! Reports, per N:
//! - socket writes per frame (one `poll_write` that accepted bytes is one
//!   write system call on a real socket);
//! - bytes per frame;
//! - ns per frame (criterion's time; one iteration is one frame).
//!
//! Run: `cargo bench -p ferrosa-net --features bench-support --bench lane_write_packing`

use std::time::{Duration, Instant};

use bytes::Bytes;
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use ferrosa_net::bench_support::CountedLane;

/// Body bytes of a replica write; with the 44-byte header, a 250-byte frame.
const BODY: usize = 206;
/// Concurrent senders.
const SENDERS: [usize; 3] = [1, 8, 64];
/// Frames sent for the writes-per-frame summary at each N.
const SUMMARY_FRAMES: usize = 64 * 1024;
/// Worker threads: the data runtime of a small node.
const WORKERS: usize = 4;

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(WORKERS)
        .enable_all()
        .build()
        .expect("bench runtime")
}

/// Send `frames` frames from `senders` concurrent senders; return the time
/// it took, and the socket writes and bytes it cost.
async fn run(
    lane: &std::sync::Arc<CountedLane>,
    senders: usize,
    frames: usize,
) -> (Duration, usize, usize) {
    assert!(
        senders >= 1 && frames >= senders,
        "{senders} senders, {frames} frames"
    );
    let body = Bytes::from(vec![0xA5u8; BODY]);
    let writes_before = lane.writes();
    let bytes_before = lane.bytes_written();
    let started = Instant::now();
    let mut tasks = Vec::with_capacity(senders);
    for sender in 0..senders {
        // Split `frames` as evenly as possible.
        let share = frames / senders + usize::from(sender < frames % senders);
        let lane = std::sync::Arc::clone(lane);
        let body = body.clone();
        tasks.push(tokio::spawn(async move {
            for _ in 0..share {
                lane.send_mutation(body.clone())
                    .await
                    .expect("replica write acked");
            }
        }));
    }
    for task in tasks {
        task.await.expect("sender task");
    }
    let elapsed = started.elapsed();
    (
        elapsed,
        lane.writes() - writes_before,
        lane.bytes_written() - bytes_before,
    )
}

fn bench_lane_write_packing(c: &mut Criterion) {
    let rt = runtime();
    let lane = std::sync::Arc::new(rt.block_on(CountedLane::connect()).expect("counted lane"));

    // The counts: a fixed run per N, printed once.
    for senders in SENDERS {
        let (elapsed, writes, bytes) = rt.block_on(run(&lane, senders, SUMMARY_FRAMES));
        let frames = SUMMARY_FRAMES as f64;
        eprintln!(
            "lane_write_packing N={senders:>2}: {:.3} writes/frame, {:.1} bytes/frame, {:.0} ns/frame ({SUMMARY_FRAMES} frames, {writes} writes)",
            writes as f64 / frames,
            bytes as f64 / frames,
            elapsed.as_nanos() as f64 / frames,
        );
    }

    let mut group = c.benchmark_group("lane_write_packing");
    group.throughput(Throughput::Elements(1));
    for senders in SENDERS {
        group.bench_with_input(
            BenchmarkId::new("senders", senders),
            &senders,
            |b, &senders| {
                b.iter_custom(|iters| {
                    let frames = usize::try_from(iters)
                        .expect("iters fit usize")
                        .max(senders);
                    let (elapsed, _, _) = rt.block_on(run(&lane, senders, frames));
                    // Per-iteration time: scale to the frames actually sent.
                    elapsed.mul_f64(iters as f64 / frames as f64)
                });
            },
        );
    }
    group.finish();
}

criterion_group!(benches, bench_lane_write_packing);
criterion_main!(benches);

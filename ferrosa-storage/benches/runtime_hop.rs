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

//! Cost of a request crossing from one tokio runtime to another.
//!
//! A client write arrives on a `cql-rt` worker and its replica sends go
//! through `data-rt` (the internode lane actors), so it crosses runtimes and
//! threads. This bench prices that hop against doing the same small unit of
//! work inline, to decide how far to go toward "one request stays on one
//! thread". `path_handoff` already prices the other hop the coordinator makes
//! (a worker to the blocking pool); this one does not repeat it.
//!
//! Cases, each `seq` (one request at a time: latency of a hop) and `conc64`
//! (64 in flight: cost when every worker is busy):
//!
//! - `inline`: the work runs on the requesting task, which then yields once,
//!   as a request between frames does, so both cases suspend once.
//! - `hop`: the task spawns the work on a second multi-thread runtime and
//!   awaits a oneshot reply. Two runtimes of `cores / 2` workers each.
//! - `hop_oversubscribed`: as `hop`, with `3 * cores` workers per runtime, so
//!   `6 * cores` in all: 26 workers on 4 vCPU is the lab's ratio.
//! - `inline_oversubscribed`: control for the above; `inline` on a runtime of
//!   `6 * cores` workers, so oversubscription and the hop can be told apart.
//!
//! `cores` is `available_parallelism()`, or `RUNTIME_HOP_CORES` when set (it
//! sizes the runtimes; it does not restrict the CPUs the process may use).
//! `RUNTIME_HOP_CPU=1` prints CPU per operation (user + system, from
//! `getrusage`) for the `conc64` cases instead of running criterion: CPU per
//! operation is what limits a CPU-bound server, and wall time on a shared
//! machine is not.
//!
//! Not measured here: the internode lane actor itself, socket I/O, the
//! blocking pool, real request decoding.
use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use std::hint::black_box;
use std::time::{Duration, Instant};
use tokio::runtime::{Handle, Runtime};

const IN_FLIGHT: usize = 64;
/// Bytes hashed per unit of work: a small, fixed CPU cost (~100-200 ns).
const WORK_BYTES: usize = 256;

/// The unit of work: FNV-1a over `WORK_BYTES` bytes derived from `seed`.
fn work(seed: u64) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64 ^ seed;
    for i in 0..WORK_BYTES as u64 {
        hash ^= black_box(i.wrapping_mul(seed | 1)) & 0xff;
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

fn runtime(name: &str, workers: usize) -> Runtime {
    assert!(workers > 0, "{name}: a runtime needs at least one worker");
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .thread_name(name)
        .enable_all()
        .build()
        .unwrap_or_else(|e| panic!("{name}: build runtime: {e}"))
}

/// One request: the work inline (then one yield), or on `remote` with the
/// answer returned through a oneshot.
async fn request(remote: Option<&Handle>, i: u64) -> u64 {
    match remote {
        None => {
            let out = work(black_box(i));
            tokio::task::yield_now().await;
            out
        }
        Some(remote) => {
            let (tx, rx) = tokio::sync::oneshot::channel();
            remote.spawn(async move {
                if tx.send(work(black_box(i))).is_err() {
                    panic!("requester dropped before the hop replied");
                }
            });
            rx.await.expect("hop task dropped its reply")
        }
    }
}

/// Run `total` requests over `tasks` concurrent tasks on `home` and return the
/// wall time for exactly `total`.
fn drive(home: &Runtime, remote: Option<&Handle>, tasks: usize, total: u64) -> Duration {
    assert!(tasks > 0 && total > 0, "empty drive");
    let per_task = (total as usize).div_ceil(tasks);
    let started = Instant::now();
    home.block_on(async {
        let mut joins = Vec::with_capacity(tasks);
        for t in 0..tasks {
            let remote = remote.cloned();
            joins.push(tokio::spawn(async move {
                let mut acc = 0u64;
                for n in 0..per_task {
                    acc ^= request(remote.as_ref(), (t * 7919 + n) as u64).await;
                }
                black_box(acc);
            }));
        }
        for j in joins {
            j.await.expect("bench task panicked");
        }
    });
    started
        .elapsed()
        .mul_f64(total as f64 / (per_task * tasks) as f64)
}

/// Process CPU seconds (user + system) so far.
fn cpu_seconds() -> f64 {
    let mut u: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: `u` is a valid, writable rusage for the duration of the call.
    let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut u) };
    assert_eq!(rc, 0, "getrusage failed");
    let secs = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
    secs(u.ru_utime) + secs(u.ru_stime)
}

struct Case {
    name: &'static str,
    home: Runtime,
    remote: Option<Runtime>,
}

fn cases(cores: usize) -> Vec<Case> {
    let half = (cores / 2).max(1);
    vec![
        Case {
            name: "inline",
            home: runtime("hop-home", half),
            remote: None,
        },
        Case {
            name: "hop",
            home: runtime("hop-home", half),
            remote: Some(runtime("hop-remote", half)),
        },
        Case {
            name: "hop_oversubscribed",
            home: runtime("hop-home", 3 * cores),
            remote: Some(runtime("hop-remote", 3 * cores)),
        },
        Case {
            name: "inline_oversubscribed",
            home: runtime("hop-home", 6 * cores),
            remote: None,
        },
    ]
}

/// CPU and wall per operation with 64 requests in flight, three rounds per
/// case, one JSON line each so the spread is visible.
fn cpu_ledger(cores: usize, cases: &[Case]) {
    const OPS: u64 = 1_000_000;
    for case in cases {
        let remote = case.remote.as_ref().map(Runtime::handle);
        drive(&case.home, remote, IN_FLIGHT, OPS / 4);
        for round in 0..3 {
            let c0 = cpu_seconds();
            let wall = drive(&case.home, remote, IN_FLIGHT, OPS);
            let c1 = cpu_seconds();
            println!(
                "{{\"case\":\"{}\",\"cores\":{},\"round\":{},\"ops\":{},\
                 \"cpu_ns_per_op\":{:.1},\"wall_ns_per_op\":{:.1}}}",
                case.name,
                cores,
                round,
                OPS,
                (c1 - c0) * 1e9 / OPS as f64,
                wall.as_secs_f64() * 1e9 / OPS as f64,
            );
        }
    }
}

fn bench(c: &mut Criterion) {
    let cores = std::env::var("RUNTIME_HOP_CORES")
        .ok()
        .map(|v| {
            v.trim()
                .parse::<usize>()
                .ok()
                .filter(|n| *n > 0)
                .unwrap_or_else(|| panic!("RUNTIME_HOP_CORES = {v:?} is not a positive number"))
        })
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, |n| n.get()));
    let cases = cases(cores);
    assert_ne!(
        work(1),
        work(2),
        "the unit of work must depend on its input"
    );
    if std::env::var_os("RUNTIME_HOP_CPU").is_some() {
        cpu_ledger(cores, &cases);
        return;
    }
    let mut group = c.benchmark_group("runtime_hop");
    group.throughput(Throughput::Elements(1));
    for case in &cases {
        let remote = case.remote.as_ref().map(Runtime::handle);
        for (load, tasks) in [("seq", 1usize), ("conc64", IN_FLIGHT)] {
            group.bench_function(format!("{}/{load}", case.name), |b| {
                b.iter_custom(|iters| drive(&case.home, remote, tasks, iters))
            });
        }
    }
    group.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default().sample_size(20)
        .warm_up_time(Duration::from_secs(1)).measurement_time(Duration::from_secs(3));
    targets = bench
}
criterion_main!(benches);

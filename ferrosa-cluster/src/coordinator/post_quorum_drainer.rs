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

//! Long-lived drainers for the replica writes still outstanding after a
//! write's consistency level is met.
//!
//! A write's remote replica sends are futures of the coordinator's task
//! (`ReplicaFanOut`). Once the client has been answered, the sends still
//! pending, together with the hints for those that fail, are wrapped in one
//! *drain job*. The job used to get a spawned task of its own, once per write
//! (t_893c8af8: 3.6% of node CPU in a lab flame graph). It now goes to one of a
//! few long-lived shard tasks, each polling a `FuturesUnordered` of jobs.
//!
//! # Bounds
//!
//! - Each shard's queue is a bounded channel. Its capacity is the coordinator's
//!   post-quorum drain budget (`[cluster] post_quorum_drain_limit`) divided by
//!   the shard count, so no new tunable exists and a malformed budget already
//!   refuses startup.
//! - A shard moves each job from its queue into its `FuturesUnordered` as soon
//!   as it is polled. A job that came from a quorum holds either a drain permit
//!   or its client's admission permit, so the jobs held across all shards are
//!   bounded by the drain budget plus the write concurrency limit.
//!
//! # Overflow
//!
//! When the chosen shard's queue is full, the job is spawned as its own task:
//! the behaviour before this module existed, so nothing is dropped and no hint is
//! lost. Each overflowed job increments
//! `ferrosa_coordinator_post_quorum_drainer_overflow_total`. The start and end of
//! each overflow episode are logged (WARN when it starts, INFO when the queue
//! accepts again), not each job.
//!
//! # Drainer death
//!
//! A panic inside a job is caught at the job boundary. It is logged at ERROR
//! and counted in `ferrosa_coordinator_replica_write_lost_total`, and the shard
//! keeps running. A shard can only end when every sender is gone (its
//! coordinator was dropped) or its runtime shuts down. A send to an ended shard
//! fails with `Closed`, and the job falls back to its own task, counted in the
//! overflow metric and logged at ERROR. Without a runtime at all, a job cannot be
//! driven; that is logged at ERROR and counted as lost.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::OnceLock;

use futures::stream::{FuturesUnordered, StreamExt};
use futures::FutureExt;
use tokio::sync::mpsc::{self, error::TrySendError};

use super::metrics;

/// One write's post-quorum work: its pending replica sends, their hints, and
/// the permit that bounds it.
pub(crate) type DrainJob = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Upper bound on shards, whatever the core count.
const MAX_SHARDS: usize = 16;

pub(crate) struct PostQuorumDrainer {
    /// Started on the first submitted job, on the runtime that submits it.
    shards: OnceLock<Vec<mpsc::Sender<DrainJob>>>,
    shard_count: usize,
    queue_capacity: usize,
    next: AtomicUsize,
    overflowing: AtomicBool,
}

impl PostQuorumDrainer {
    /// `drain_limit` is the coordinator's post-quorum drain budget; the shard
    /// queues share it.
    pub(crate) fn new(drain_limit: usize) -> Self {
        assert!(drain_limit > 0, "post-quorum drain limit must be positive");
        let cores = std::thread::available_parallelism().map_or(1, usize::from);
        let shard_count = cores.clamp(1, MAX_SHARDS);
        Self {
            shards: OnceLock::new(),
            shard_count,
            queue_capacity: (drain_limit / shard_count).max(1),
            next: AtomicUsize::new(0),
            overflowing: AtomicBool::new(false),
        }
    }

    /// Hand `job` to a shard; never drops it (see the module docs).
    pub(crate) fn submit(&self, job: DrainJob) {
        let Some(shards) = self.started() else {
            run_without_drainer(job, "no tokio runtime to start the drainer on");
            return;
        };
        debug_assert_eq!(shards.len(), self.shard_count);
        let shard = self.next.fetch_add(1, Ordering::Relaxed) % shards.len();
        match shards[shard].try_send(job) {
            Ok(()) => {
                if self.overflowing.swap(false, Ordering::Relaxed) {
                    tracing::info!("post-quorum drainer queue accepting again");
                }
            }
            Err(TrySendError::Full(job)) => {
                metrics::inc_post_quorum_drainer_overflow();
                if !self.overflowing.swap(true, Ordering::Relaxed) {
                    tracing::warn!(
                        shard,
                        capacity = self.queue_capacity,
                        "post-quorum drainer queue full: draining overflow on a task per write"
                    );
                }
                spawn_job(job);
            }
            Err(TrySendError::Closed(job)) => {
                metrics::inc_post_quorum_drainer_overflow();
                tracing::error!(
                    shard,
                    "post-quorum drainer shard has ended: draining on a task per write"
                );
                spawn_job(job);
            }
        }
    }

    fn started(&self) -> Option<&Vec<mpsc::Sender<DrainJob>>> {
        if let Some(shards) = self.shards.get() {
            return Some(shards);
        }
        let runtime = tokio::runtime::Handle::try_current().ok()?;
        Some(self.shards.get_or_init(|| {
            (0..self.shard_count)
                .map(|_| {
                    let (tx, rx) = mpsc::channel(self.queue_capacity);
                    runtime.spawn(run_shard(rx));
                    tx
                })
                .collect()
        }))
    }
}

/// Poll jobs until every sender is gone and every job has finished.
async fn run_shard(mut queue: mpsc::Receiver<DrainJob>) {
    let mut jobs = FuturesUnordered::new();
    let mut open = true;
    loop {
        tokio::select! {
            job = queue.recv(), if open => match job {
                Some(job) => jobs.push(isolate(job)),
                None => open = false,
            },
            Some(()) = jobs.next(), if !jobs.is_empty() => {}
            else => break,
        }
    }
}

/// A panic in one job is that job's loss, not the shard's.
fn isolate(job: DrainJob) -> impl Future<Output = ()> {
    AssertUnwindSafe(job).catch_unwind().map(|outcome| {
        if outcome.is_err() {
            metrics::inc_replica_write_lost();
            tracing::error!("post-quorum drain job panicked; its replica writes are lost");
        }
    })
}

fn spawn_job(job: DrainJob) {
    match tokio::runtime::Handle::try_current() {
        Ok(runtime) => {
            runtime.spawn(isolate(job));
        }
        Err(e) => run_without_drainer(job, &e.to_string()),
    }
}

fn run_without_drainer(job: DrainJob, why: &str) {
    drop(job);
    metrics::inc_replica_write_lost();
    tracing::error!(
        why,
        "post-quorum replica writes dropped unfinished; those replicas will need hints \
         from another write or repair"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::sync::Arc;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn jobs_run_on_long_lived_shards_not_a_task_each() {
        let drainer = PostQuorumDrainer::new(64);
        let done = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(tokio::sync::Notify::new());
        // First job starts the shards.
        drainer.submit(Box::pin(async {}));
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let metrics = tokio::runtime::Handle::current().metrics();
        let baseline = metrics.num_alive_tasks();
        for _ in 0..32 {
            let done = done.clone();
            let gate = gate.clone();
            drainer.submit(Box::pin(async move {
                gate.notified().await;
                done.fetch_add(1, Ordering::Relaxed);
            }));
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(
            metrics.num_alive_tasks(),
            baseline,
            "32 pending jobs must not add a task"
        );
        gate.notify_waiters();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while done.load(Ordering::Relaxed) != 32 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "jobs did not finish"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn a_full_queue_overflows_to_a_task_and_still_runs_the_job() {
        // Current-thread runtime: the shard cannot run while this loop submits,
        // so a capacity-1 queue is full after the first job, and every later
        // job must overflow to a task and still run.
        let drainer = PostQuorumDrainer {
            shards: OnceLock::new(),
            shard_count: 1,
            queue_capacity: 1,
            next: AtomicUsize::new(0),
            overflowing: AtomicBool::new(false),
        };
        let before = metrics::post_quorum_drainer_overflow_total();
        let done = Arc::new(AtomicUsize::new(0));
        for _ in 0..16 {
            let done = done.clone();
            drainer.submit(Box::pin(async move {
                done.fetch_add(1, Ordering::Relaxed);
            }));
        }
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while done.load(Ordering::Relaxed) != 16 {
            assert!(tokio::time::Instant::now() < deadline, "a job was dropped");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(
            metrics::post_quorum_drainer_overflow_total() > before,
            "a burst into a capacity-1 queue overflows and is counted"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_panicking_job_does_not_end_its_shard() {
        let drainer = PostQuorumDrainer {
            shards: OnceLock::new(),
            shard_count: 1,
            queue_capacity: 8,
            next: AtomicUsize::new(0),
            overflowing: AtomicBool::new(false),
        };
        drainer.submit(Box::pin(async { panic!("drain job panics") }));
        let (tx, rx) = tokio::sync::oneshot::channel();
        drainer.submit(Box::pin(async move {
            tx.send(()).expect("test receiver alive");
        }));
        tokio::time::timeout(std::time::Duration::from_secs(5), rx)
            .await
            .expect("the shard survived the panic and ran the next job")
            .expect("job ran");
        let shards = drainer.shards.get().expect("started");
        assert!(!shards[0].is_closed(), "the shard is still running");
    }
}

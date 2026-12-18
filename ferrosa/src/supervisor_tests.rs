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

//! Tests for [`super`]: the flusher and the maintenance loop are restarted
//! within their intensity, observable while impaired, and escalate past it.
//!
//! Background: 2026-10-02, node2. `storage-flush` panicked in the SSTable
//! encoder, the maintenance loop logged `flush task panicked e=channel closed`
//! once, and from then on the node flushed, compacted and persisted nothing
//! while `/readyz` answered 200 (t_7681b32b).

use super::*;
use std::sync::atomic::Ordering;

const PERIOD: Duration = Duration::from_secs(3600);

fn intensity(max_restarts: u32) -> RestartIntensity {
    RestartIntensity {
        max_restarts,
        period: PERIOD,
    }
}

/// A supervisor whose escalation only counts, so a test can observe it.
fn flush_supervisor(
    max_restarts: u32,
    stall_deadline: Duration,
) -> (FlushSupervisor, Arc<SupervisionStatus>, Arc<AtomicU64>) {
    let status = Arc::new(SupervisionStatus::default());
    let escalations = Arc::new(AtomicU64::new(0));
    let supervisor = FlushSupervisor::new(
        status.clone(),
        intensity(max_restarts),
        stall_deadline,
        Arc::new(EscalationPolicy::Record(escalations.clone())),
    );
    (supervisor, status, escalations)
}

fn ok() -> ferrosa_common::Result<()> {
    Ok(())
}

// ---------------------------------------------------------------------------
// (a) a panicking flush is restarted and flushing resumes
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_panicking_flush_is_restarted_and_flushing_resumes() {
    let (mut flusher, status, escalations) = flush_supervisor(3, Duration::from_secs(30));

    let run = flusher
        .run("storage-flush", || panic!("encoder exploded"))
        .await;
    assert_eq!(run, FlushRun::Panicked);
    assert_eq!(status.failures(Child::StorageFlush, FailureKind::Panic), 1);
    assert_eq!(
        status.restarts(Child::StorageFlush),
        1,
        "a panic is followed by a restart"
    );

    let run = flusher.run("storage-flush", ok).await;
    assert_eq!(run, FlushRun::Flushed, "the next attempt runs and flushes");
    assert!(
        status.impaired().is_empty(),
        "a successful flush clears the impaired state"
    );
    assert_eq!(escalations.load(Ordering::SeqCst), 0, "within intensity");
}

// ---------------------------------------------------------------------------
// (c) the impaired state is observable: health report and metrics
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_panicked_flush_is_reported_impaired_with_its_cause() {
    let (mut flusher, status, _) = flush_supervisor(3, Duration::from_secs(30));
    flusher
        .run("storage-flush", || panic!("complex col_idx 8 path=None"))
        .await;

    let impaired = status.impaired();
    assert_eq!(impaired.len(), 1, "{impaired:?}");
    assert_eq!(impaired[0].0, "storage_flush");
    assert!(
        impaired[0].1.contains("complex col_idx 8 path=None"),
        "the panic message is the reason: {impaired:?}"
    );

    let mut metrics = String::new();
    status.render_prometheus(&mut metrics);
    assert!(
        metrics.contains("ferrosa_supervised_task_up{task=\"storage_flush\"} 0\n"),
        "{metrics}"
    );
    assert!(
        metrics.contains(
            "ferrosa_supervised_task_failures_total{task=\"storage_flush\",kind=\"panic\"} 1\n"
        ),
        "{metrics}"
    );
    assert!(
        metrics.contains("ferrosa_supervised_task_restarts_total{task=\"storage_flush\"} 1\n"),
        "{metrics}"
    );
    assert!(
        metrics.contains("ferrosa_supervised_task_up{task=\"maintenance_loop\"} 1\n"),
        "every supervised task is exported, healthy ones as 1: {metrics}"
    );
}

/// A flush that RETURNS an error is impaired until one succeeds, but is not a
/// crash: it never counts toward the restart intensity.
#[tokio::test]
async fn a_failing_flush_is_impaired_until_one_succeeds_and_never_escalates() {
    let (mut flusher, status, escalations) = flush_supervisor(1, Duration::from_secs(30));
    for _ in 0..10 {
        let run = flusher
            .run("storage-flush", || {
                Err(ferrosa_common::Error::Io(std::io::Error::other(
                    "disk full",
                )))
            })
            .await;
        assert_eq!(run, FlushRun::Failed);
    }
    assert_eq!(status.failures(Child::StorageFlush, FailureKind::Error), 10);
    assert!(status.impaired()[0].1.contains("disk full"));
    assert_eq!(escalations.load(Ordering::SeqCst), 0);

    flusher.run("storage-flush", ok).await;
    assert!(status.impaired().is_empty());
}

// ---------------------------------------------------------------------------
// (d) exceeding the restart intensity escalates
// ---------------------------------------------------------------------------

#[tokio::test]
async fn exceeding_the_flush_restart_intensity_escalates() {
    let (mut flusher, _status, escalations) = flush_supervisor(3, Duration::from_secs(30));
    for attempt in 1..=3 {
        flusher
            .run("storage-flush", || panic!("deterministic"))
            .await;
        assert_eq!(
            escalations.load(Ordering::SeqCst),
            0,
            "{attempt} panics are within an intensity of 3"
        );
    }
    flusher
        .run("storage-flush", || panic!("deterministic"))
        .await;
    assert_eq!(
        escalations.load(Ordering::SeqCst),
        1,
        "the 4th panic inside the period exceeds max_restarts=3"
    );
}

#[test]
fn failures_older_than_the_period_leave_the_window() {
    let window = IntensityWindow::new(RestartIntensity {
        max_restarts: 2,
        period: Duration::from_secs(60),
    });
    let start = Instant::now();
    assert_eq!(window.record(start), 1);
    assert_eq!(window.record(start + Duration::from_secs(10)), 2);
    assert_eq!(
        window.record(start + Duration::from_secs(65)),
        2,
        "the failure at t=0 aged out of the 60s period"
    );
    assert_eq!(window.record(start + Duration::from_secs(66)), 3);
}

// ---------------------------------------------------------------------------
// a hung flush must not wedge the maintenance loop, and must be reported
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_hung_flush_is_reported_stalled_without_blocking_the_caller() {
    let (mut flusher, status, _) = flush_supervisor(5, Duration::from_millis(50));
    let (release, gate) = std::sync::mpsc::channel::<()>();

    let started = Instant::now();
    let run = flusher
        .run("storage-flush", move || {
            gate.recv().expect("test releases the flush");
            Ok(())
        })
        .await;
    assert_eq!(run, FlushRun::Stalled);
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the caller gets control back at the stall deadline"
    );
    assert!(flusher.is_busy());
    assert_eq!(status.failures(Child::StorageFlush, FailureKind::Stall), 1);
    assert!(
        status.impaired()[0].1.contains("stalled"),
        "{:?}",
        status.impaired()
    );

    let spawned_while_busy = Arc::new(AtomicU64::new(0));
    let counter = spawned_while_busy.clone();
    let run = flusher
        .run("storage-flush", move || {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
        .await;
    assert_eq!(
        run,
        FlushRun::Busy,
        "no second flush thread while one is in flight"
    );

    release.send(()).expect("release the hung flush");
    // Bounded wait for the released thread to report.
    for _ in 0..200 {
        let run = flusher.run("storage-flush", ok).await;
        if run != FlushRun::Busy {
            assert_eq!(run, FlushRun::Flushed);
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!flusher.is_busy());
    assert_eq!(spawned_while_busy.load(Ordering::SeqCst), 0);
    assert!(
        status.impaired().is_empty(),
        "the hung flush finished and a new one succeeded"
    );
}

#[tokio::test]
async fn a_flush_hung_for_good_escalates() {
    let (mut flusher, status, escalations) = flush_supervisor(2, Duration::from_millis(20));
    let (_never_released, gate) = std::sync::mpsc::channel::<()>();
    let run = flusher
        .run("storage-flush", move || {
            // Returns only when the test ends and drops the sender.
            let _ = gate.recv();
            Ok(())
        })
        .await;
    assert_eq!(run, FlushRun::Stalled);

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(flusher.run("storage-flush", ok).await, FlushRun::Busy);
    assert!(
        status.failures(Child::StorageFlush, FailureKind::Stall) >= 3,
        "one stall is recorded per elapsed deadline"
    );
    assert_eq!(
        escalations.load(Ordering::SeqCst),
        1,
        "a flush that never returns exceeds the intensity and escalates once"
    );
}

// ---------------------------------------------------------------------------
// the maintenance loop itself is supervised
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_panicking_maintenance_loop_is_restarted_then_escalates() {
    let status = Arc::new(SupervisionStatus::default());
    let escalations = Arc::new(AtomicU64::new(0));
    let starts = Arc::new(AtomicU64::new(0));
    let counter = starts.clone();
    supervise(
        Child::MaintenanceLoop,
        status.clone(),
        intensity(2),
        Arc::new(EscalationPolicy::Record(escalations.clone())),
        move || {
            let n = counter.fetch_add(1, Ordering::SeqCst);
            async move { panic!("maintenance tick {n} panicked") }
        },
    )
    .await;

    assert_eq!(
        starts.load(Ordering::SeqCst),
        3,
        "started, then restarted twice"
    );
    assert_eq!(status.restarts(Child::MaintenanceLoop), 2);
    assert_eq!(
        status.failures(Child::MaintenanceLoop, FailureKind::Panic),
        3
    );
    assert_eq!(escalations.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_maintenance_loop_that_returns_is_a_failure() {
    let status = Arc::new(SupervisionStatus::default());
    let escalations = Arc::new(AtomicU64::new(0));
    supervise(
        Child::MaintenanceLoop,
        status.clone(),
        intensity(0),
        Arc::new(EscalationPolicy::Record(escalations.clone())),
        || async {},
    )
    .await;
    assert_eq!(
        status.failures(Child::MaintenanceLoop, FailureKind::Exit),
        1
    );
    assert_eq!(escalations.load(Ordering::SeqCst), 1);
}

// ---------------------------------------------------------------------------
// (d) production escalation: sync the commit log, then crash with context
// ---------------------------------------------------------------------------

/// Run the real `AbortProcess` escalation in a child test process: it must
/// sync the commit log, print a FATAL line naming the task and its last
/// failure, and die by SIGABRT (a crash, which `KeepAlive { Crashed }`
/// restarts — a clean `exit(1)` is not restarted on the native cluster).
#[test]
fn production_escalation_syncs_the_commit_log_and_aborts_with_context() {
    const CHILD_ENV: &str = "FERROSA_TEST_SUPERVISOR_ABORT_CHILD";
    if std::env::var_os(CHILD_ENV).is_some() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Arc::new(
            ferrosa_storage::StorageEngine::new(
                ferrosa_storage::StorageEngineConfig::test_config(dir.path()),
                None,
            )
            .expect("engine"),
        );
        let status = Arc::new(SupervisionStatus::default());
        let mut flusher = FlushSupervisor::new(
            status,
            intensity(0),
            Duration::from_secs(30),
            Arc::new(EscalationPolicy::AbortProcess { engine }),
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        runtime.block_on(flusher.run("storage-flush", || panic!("poisoned memtable")));
        unreachable!("AbortProcess must not return");
    }

    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "supervisor::tests::production_escalation_syncs_the_commit_log_and_aborts_with_context",
            "--nocapture",
        ])
        .env(CHILD_ENV, "1")
        .output()
        .expect("launch the escalation child");
    let stderr = String::from_utf8_lossy(&output.stderr);
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(
        output.status.signal(),
        Some(libc_sigabrt()),
        "escalation must abort (SIGABRT): {:?}\n{stderr}",
        output.status
    );
    let fatal = stderr
        .lines()
        .find(|line| line.starts_with("FATAL: supervised task"))
        .unwrap_or_else(|| panic!("no FATAL line:\n{stderr}"));
    assert!(fatal.contains("task=storage_flush"), "{fatal}");
    assert!(fatal.contains("poisoned memtable"), "{fatal}");
    assert!(fatal.contains("commit_log_sync=ok"), "{fatal}");
}

fn libc_sigabrt() -> i32 {
    6
}

// ---------------------------------------------------------------------------
// P0-6 (t_88479cda): the commit log's fsync thread is supervised
// ---------------------------------------------------------------------------

use ferrosa_storage::commitlog::SyncHealthSnapshot;

fn healthy_sync() -> SyncHealthSnapshot {
    SyncHealthSnapshot {
        has_sync_thread: true,
        dead: false,
        failing: false,
        panics: 0,
        sync_failures: 0,
        restarts: 0,
        unsynced_for: None,
        stall_deadline: Duration::from_secs(2),
        last_failure: None,
        attempts_started: 0,
        attempts_completed: 0,
        attempt_elapsed: None,
    }
}

/// A sync thread whose health the test sets; a restart revives it.
struct FakeSync {
    health: ArcSwap<SyncHealthSnapshot>,
    restarts: AtomicU64,
}

impl FakeSync {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            health: ArcSwap::from_pointee(healthy_sync()),
            restarts: AtomicU64::new(0),
        })
    }

    fn set(&self, update: impl FnOnce(&mut SyncHealthSnapshot)) {
        let mut next = self.health.load_full().as_ref().clone();
        update(&mut next);
        self.health.store(Arc::new(next));
    }
}

impl CommitLogSyncTarget for FakeSync {
    fn sync_health(&self) -> SyncHealthSnapshot {
        self.health.load_full().as_ref().clone()
    }

    fn restart_sync(&self) -> ferrosa_common::Result<bool> {
        if !self.health.load().dead {
            return Ok(false);
        }
        self.restarts.fetch_add(1, Ordering::SeqCst);
        self.set(|h| {
            h.dead = false;
            h.restarts += 1;
        });
        Ok(true)
    }
}

use arc_swap::ArcSwap;

fn sync_supervisor<T: CommitLogSyncTarget>(
    target: Arc<T>,
    max_restarts: u32,
) -> (
    CommitLogSyncSupervisor<T>,
    Arc<SupervisionStatus>,
    Arc<AtomicU64>,
) {
    let status = Arc::new(SupervisionStatus::default());
    let escalations = Arc::new(AtomicU64::new(0));
    let supervisor = CommitLogSyncSupervisor::new(
        target,
        status.clone(),
        intensity(max_restarts),
        Arc::new(EscalationPolicy::Record(escalations.clone())),
    );
    (supervisor, status, escalations)
}

fn metrics(status: &SupervisionStatus) -> String {
    let mut out = String::new();
    status.render_prometheus(&mut out);
    out
}

#[test]
fn a_dead_commit_log_sync_thread_is_reported_restarted_and_recovers() {
    let target = FakeSync::new();
    let (mut supervisor, status, escalations) = sync_supervisor(target.clone(), 3);
    supervisor.check();
    assert!(status.impaired().is_empty(), "healthy at start");

    target.set(|h| {
        h.dead = true;
        h.panics = 1;
        h.unsynced_for = Some(Duration::from_millis(5));
        h.last_failure = Some("commitlog-periodic-sync panicked: boom".into());
    });
    supervisor.check();

    assert_eq!(target.restarts.load(Ordering::SeqCst), 1, "restarted");
    assert_eq!(status.failures(Child::CommitLogSync, FailureKind::Panic), 1);
    assert_eq!(status.restarts(Child::CommitLogSync), 1);
    let impaired = status.impaired();
    assert_eq!(impaired.len(), 1, "{impaired:?}");
    assert_eq!(impaired[0].0, "commitlog_sync");
    assert!(impaired[0].1.contains("boom"), "{impaired:?}");
    let text = metrics(&status);
    assert!(
        text.contains("ferrosa_supervised_task_up{task=\"commitlog_sync\"} 0\n"),
        "readiness and the metric flip while the restarted thread has not synced: {text}"
    );
    assert!(
        text.contains(
            "ferrosa_supervised_task_failures_total{task=\"commitlog_sync\",kind=\"panic\"} 1\n"
        ),
        "{text}"
    );

    // The restarted thread syncs what the dead one left.
    target.set(|h| h.unsynced_for = None);
    supervisor.check();
    assert!(status.impaired().is_empty(), "recovered");
    assert!(metrics(&status).contains("ferrosa_supervised_task_up{task=\"commitlog_sync\"} 1\n"));
    assert_eq!(escalations.load(Ordering::SeqCst), 0);
}

/// A slow disk is not a dead sync thread. Seen on the native cluster
/// 2026-10-04: fsyncs of 1–2 s under load each passed the 2 s deadline once
/// and then completed; the fourth such episode in an hour aborted the node,
/// which fixes nothing (the disk is still slow) and adds a replay's I/O.
/// Each episode still refuses writes and reports not ready while it lasts.
#[test]
fn slow_fsync_episodes_that_recover_never_escalate() {
    let target = FakeSync::new();
    let (mut supervisor, status, escalations) = sync_supervisor(target.clone(), 3);

    for _ in 0..6 {
        target.set(|h| h.unsynced_for = Some(Duration::from_millis(2300)));
        supervisor.check();
        assert!(
            !status.impaired().is_empty(),
            "writes refused during the stall"
        );
        target.set(|h| h.unsynced_for = None);
        supervisor.check();
        assert!(
            status.impaired().is_empty(),
            "recovered once an fsync completed"
        );
    }

    assert_eq!(
        escalations.load(Ordering::SeqCst),
        0,
        "a recovered stall is not a crash"
    );
    assert_eq!(
        status.failures(Child::CommitLogSync, FailureKind::Stall),
        6,
        "every stall stays observable in the failure metric"
    );
}

/// A sync thread that keeps completing fsyncs while a backlog persists must
/// never escalate, however long that backlog stays past the deadline.
///
/// Live cluster 2026-10-06: node3's oldest unsynced write sat ~2 s past the 2 s
/// deadline while the thread completed an fsync every few hundred ms. The
/// supervisor counts one failure per deadline the *backlog* has waited, so a
/// continuously-written node reports 4 failures in ~8 s — past
/// `max_restarts = 3` — and aborts, replaying I/O on a machine already short of
/// it. The thread is provably alive (`attempts_completed` keeps rising), so no
/// death occurred and none may be counted.
#[test]
fn a_busy_sync_thread_that_keeps_completing_a_backlog_past_the_deadline_never_escalates() {
    let target = FakeSync::new();
    let (mut supervisor, status, escalations) = sync_supervisor(target.clone(), 3);

    // One completed fsync per sample; the oldest unsynced write stays behind.
    // `started == completed` on every sample: nothing is in flight and no
    // attempt failed, so the thread is demonstrably making progress.
    for i in 1..=12u64 {
        target.set(|h| {
            // One fsync in flight and one more completed on every sample:
            // `started == completed + 1` is a thread that is running, and the
            // backlog behind it stays past the deadline.
            h.attempts_started = i + 1;
            h.attempts_completed = i;
            h.attempt_elapsed = Some(Duration::from_millis(50));
            h.unsynced_for = Some(Duration::from_millis(1000 + i * 1000));
        });
        supervisor.check();
        assert!(
            !status.impaired().is_empty(),
            "writes are refused while the backlog is past the deadline"
        );
    }

    assert_eq!(
        escalations.load(Ordering::SeqCst),
        0,
        "a thread that completed 12 fsyncs never died; a slow disk is not a crash"
    );
    assert_eq!(
        status.failures(Child::CommitLogSync, FailureKind::Stall),
        1,
        "the episode is counted once, so the metric stays honest"
    );
    assert_eq!(
        status.sync_stall_causes(ferrosa_storage::commitlog::StallCause::DeviceSlow),
        1,
        "one episode, one cause — the label is the existing in-flight-fsync inference, \
         not a new claim about the disk"
    );
}

/// A commit-log sync stall that never recovers must not take the node down.
///
/// While the sync thread is stalled the commit log itself refuses every write
/// (`SyncHealthSnapshot::impaired()`), so a stalled node acknowledges nothing:
/// there is no unflushed work to lose and no memory to grow. Aborting therefore
/// buys only a replay and a rejoin, and the node aborts again on the next stall.
/// The node must instead keep refusing writes, stay observable, and log loudly.
#[test]
fn a_commit_log_sync_stall_that_never_recovers_logs_loudly_and_never_aborts_the_node() {
    let target = FakeSync::new();
    // max_restarts = 1: two deadlines are already past the intensity.
    let (mut supervisor, status, escalations) = sync_supervisor(target.clone(), 1);

    for i in 1..=6u64 {
        target.set(|h| {
            // One attempt in flight forever: it never completes, so no fsync
            // has been made durable and the stall is genuine, not backlog age.
            h.attempts_started = 1;
            h.attempts_completed = 0;
            h.attempt_elapsed = Some(Duration::from_millis(1000 + i * 2000));
            h.unsynced_for = Some(Duration::from_millis(1000 + i * 2000));
        });
        supervisor.check();
    }

    assert_eq!(
        escalations.load(Ordering::SeqCst),
        0,
        "a stalled commit-log sync refuses writes; killing the node adds a replay and no safety"
    );
    assert!(
        !status.impaired().is_empty(),
        "writes stay refused for as long as the stall lasts"
    );
    assert!(
        status.failures(Child::CommitLogSync, FailureKind::Stall) >= 3,
        "every deadline is still counted, so the stall stays loud and alertable"
    );
}

#[test]
fn a_stalled_commit_log_sync_counts_every_deadline_but_never_aborts_the_node() {
    let target = FakeSync::new();
    let (mut supervisor, status, escalations) = sync_supervisor(target.clone(), 2);

    target.set(|h| h.unsynced_for = Some(Duration::from_millis(2500)));
    supervisor.check();
    assert_eq!(status.failures(Child::CommitLogSync, FailureKind::Stall), 1);
    assert!(
        status.impaired()[0]
            .1
            .contains("past the 2000ms stall deadline"),
        "{:?}",
        status.impaired()
    );
    supervisor.check();
    assert_eq!(
        status.failures(Child::CommitLogSync, FailureKind::Stall),
        1,
        "the same deadline is not counted twice"
    );
    assert_eq!(
        target.restarts.load(Ordering::SeqCst),
        0,
        "a stall is not a death"
    );

    // Each further deadline of the same unbroken stall (an fsync that does not
    // return) is counted, so the stall stays loud, but none of them abort the
    // node: a stalled commit log refuses writes already, so the node is losing
    // nothing by staying up and recovering on its own.
    target.set(|h| h.unsynced_for = Some(Duration::from_millis(6100)));
    supervisor.check();
    assert_eq!(status.failures(Child::CommitLogSync, FailureKind::Stall), 3);
    target.set(|h| h.unsynced_for = Some(Duration::from_millis(8100)));
    supervisor.check();
    assert_eq!(status.failures(Child::CommitLogSync, FailureKind::Stall), 4);
    assert_eq!(
        escalations.load(Ordering::SeqCst),
        0,
        "a hung fsync no longer aborts the node; it keeps refusing writes and reporting"
    );
    assert!(
        !status.impaired().is_empty(),
        "an impaired child stays impaired until an fsync completes"
    );
}

#[test]
fn a_stall_with_no_fsync_in_flight_is_logged_and_counted_as_the_thread() {
    let target = FakeSync::new();
    let (mut supervisor, status, _escalations) = sync_supervisor(target.clone(), 2);
    // No attempt started, none completed, nothing in flight: the thread did
    // not run. started == completed == 0.
    target.set(|h| {
        h.unsynced_for = Some(Duration::from_millis(2500));
        h.attempts_started = 0;
        h.attempts_completed = 0;
        h.attempt_elapsed = None;
    });
    supervisor.check();

    let detail = &status.impaired()[0].1;
    assert!(
        detail.contains("cause=no-fsync-attempted"),
        "the log line must name the thread, not the disk: {detail}"
    );
    assert_eq!(
        status.sync_stall_causes(ferrosa_storage::commitlog::StallCause::NoAttemptIssued),
        1,
        "the stall is counted under its cause"
    );
    assert_eq!(
        status.sync_stall_causes(ferrosa_storage::commitlog::StallCause::DeviceSlow),
        0
    );
    let rendered = metrics(&status);
    assert!(
        rendered.contains("ferrosa_commitlog_sync_stalls_total{cause=\"no_attempt_issued\"} 1"),
        "{rendered}"
    );
}

#[test]
fn a_stall_with_an_fsync_in_flight_is_logged_and_counted_as_the_device() {
    let target = FakeSync::new();
    let (mut supervisor, status, _escalations) = sync_supervisor(target.clone(), 2);
    target.set(|h| {
        h.unsynced_for = Some(Duration::from_millis(2500));
        h.attempts_started = 1;
        h.attempts_completed = 0;
        h.attempt_elapsed = Some(Duration::from_millis(2400));
    });
    supervisor.check();

    let detail = &status.impaired()[0].1;
    assert!(
        detail.contains("cause=device-slow"),
        "an fsync in flight the whole time is the device, not the thread: {detail}"
    );
    assert_eq!(
        status.sync_stall_causes(ferrosa_storage::commitlog::StallCause::DeviceSlow),
        1
    );
    assert_eq!(
        status.sync_stall_causes(ferrosa_storage::commitlog::StallCause::NoAttemptIssued),
        0
    );
}

#[test]
fn the_stall_cause_is_counted_once_per_episode_not_once_per_deadline() {
    let target = FakeSync::new();
    let (mut supervisor, status, _escalations) = sync_supervisor(target.clone(), 2);
    target.set(|h| {
        h.unsynced_for = Some(Duration::from_millis(2500));
        h.attempt_elapsed = None;
    });
    supervisor.check();
    // The same unbroken stall, three deadlines later: still one episode and
    // one cause, even though further deadlines are counted as crashes.
    target.set(|h| h.unsynced_for = Some(Duration::from_millis(8100)));
    supervisor.check();

    assert_eq!(
        status.sync_stall_causes(ferrosa_storage::commitlog::StallCause::NoAttemptIssued),
        1,
        "the cause is a property of the episode, not of each deadline"
    );
}

#[test]
fn commit_log_sync_deaths_past_the_intensity_escalate_without_a_restart() {
    let target = FakeSync::new();
    let (mut supervisor, _status, escalations) = sync_supervisor(target.clone(), 1);
    for death in 1..=2u64 {
        target.set(|h| {
            h.dead = true;
            h.panics = death;
        });
        supervisor.check();
    }
    assert_eq!(escalations.load(Ordering::SeqCst), 1);
    assert_eq!(
        target.restarts.load(Ordering::SeqCst),
        1,
        "the death that exceeds the intensity escalates instead of restarting"
    );
}

#[test]
fn a_failing_commit_log_fsync_is_impaired_until_one_succeeds() {
    let target = FakeSync::new();
    let (mut supervisor, status, escalations) = sync_supervisor(target.clone(), 1);
    target.set(|h| {
        h.failing = true;
        h.sync_failures = 4;
        h.unsynced_for = Some(Duration::from_millis(20));
        h.last_failure = Some("fsync failed: EIO".into());
    });
    supervisor.check();
    assert_eq!(status.failures(Child::CommitLogSync, FailureKind::Error), 1);
    assert!(status.impaired()[0].1.contains("EIO"));
    assert_eq!(
        escalations.load(Ordering::SeqCst),
        0,
        "an error alone is not a crash"
    );

    target.set(|h| {
        h.failing = false;
        h.unsynced_for = None;
    });
    supervisor.check();
    assert!(status.impaired().is_empty());
}

/// End to end against the real commit log in its production mode
/// (Periodic): a panicked sync thread refuses writes, the supervisor reports
/// it and restarts it, and acks resume with every acked write on disk.
#[test]
fn the_supervisor_restarts_a_real_dead_commit_log_sync_thread() {
    use ferrosa_storage::commitlog::{CommitLog, CommitLogConfig, Mutation, SyncStrategyConfig};
    let dir = tempfile::tempdir().unwrap();
    let log = Arc::new(
        CommitLog::new(CommitLogConfig {
            segment_size: 1024 * 1024,
            sync_strategy: SyncStrategyConfig::Periodic {
                sync_interval: Duration::from_millis(5),
            },
            ..CommitLogConfig::test_config(dir.path())
        })
        .unwrap(),
    );
    let mutation = |table: &str| {
        Mutation::new(
            "ks".into(),
            table.into(),
            ferrosa_common::DecoratedKey::new(ferrosa_common::PartitionKey::new(b"k".to_vec())),
            Vec::new(),
            1,
        )
    };
    let wait = |what: &str, condition: &dyn Fn() -> bool| {
        let started = Instant::now();
        while !condition() {
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "timed out: {what}"
            );
            std::thread::yield_now();
        }
    };
    let (mut supervisor, status, escalations) = sync_supervisor(log.clone(), 3);

    log.append(&mutation("before")).unwrap();
    log.inject_sync_panic();
    log.append(&mutation("wakes_the_panic")).unwrap();
    wait("the sync thread to die", &|| log.sync_health().dead);
    let refused = log.append(&mutation("while_dead"));
    assert!(
        matches!(
            refused.as_ref().map_err(ferrosa_common::Error::kind),
            Err(ferrosa_common::ErrorKind::CommitLogNotDurable { .. })
        ),
        "{refused:?}"
    );

    // The dead thread left unsynced writes. On a loaded runner the death and
    // the restart can take longer than the stall deadline, so the backlog is
    // already past it when the new thread starts (CI, 2026-10-04: 2833 ms).
    // Reproduce that deterministically.
    std::thread::sleep(log.sync_health().stall_deadline + Duration::from_millis(200));

    supervisor.check();
    assert_eq!(status.failures(Child::CommitLogSync, FailureKind::Panic), 1);
    assert_eq!(status.restarts(Child::CommitLogSync), 1);
    assert!(
        !log.sync_health().dead,
        "the supervisor restarted the thread"
    );

    // Wait for the backlog to drain BEFORE expecting an ack, and note why the
    // order matters. The stall clock is the age of the OLDEST UNSYNCED WRITE,
    // not the time since the last fsync: `wakes_the_panic` was appended and
    // never synced, so it keeps ageing for as long as the thread is dead. A
    // restart does not retroactively make that write durable, so until the
    // restarted thread drains it the write path is CORRECTLY still refusing.
    //
    // Expecting the very next append to succeed therefore assumed the whole
    // die-detect-restart sequence fits inside the 2s deadline. That holds on an
    // idle machine and does not on a loaded CI runner, where it ejected a PR
    // from the merge queue: `CommitLogNotDurable ... 2054ms, past the 2000ms
    // stall deadline`. The deadline is a production durability guard and is NOT
    // the thing to relax; the unstated wall-clock assumption was.
    //
    // This still fails a broken restart: `wait` asserts after 10s, so a thread
    // that never drains the backlog times out here instead of silently passing.
    wait("the restarted thread to drain the backlog", &|| {
        log.sync_health().unsynced_for.is_none()
    });
    log.append(&mutation("after_restart"))
        .expect("acks resume once the restarted thread has drained the backlog");
    supervisor.check();
    assert!(status.impaired().is_empty(), "{:?}", status.impaired());
    assert_eq!(escalations.load(Ordering::SeqCst), 0);
}

// ---------------------------------------------------------------------------
// The flush window survives a loop restart; a hung loop is seen from outside
// ---------------------------------------------------------------------------

/// Before, each maintenance-loop incarnation built a fresh flush supervisor
/// with a fresh window, so a flush that panicked and took the loop with it
/// never reached the intensity.
#[tokio::test]
async fn the_flush_restart_window_survives_a_maintenance_loop_restart() {
    let status = Arc::new(SupervisionStatus::default());
    let escalations = Arc::new(AtomicU64::new(0));
    let window = IntensityWindow::new(intensity(3));
    let escalation = Arc::new(EscalationPolicy::Record(escalations.clone()));
    let incarnation = || {
        FlushSupervisor::with_window(
            status.clone(),
            window.clone(),
            Duration::from_secs(30),
            escalation.clone(),
        )
    };

    let mut first = incarnation();
    first.run("storage-flush", || panic!("p1")).await;
    first.run("storage-flush", || panic!("p2")).await;
    let mut second = incarnation();
    second.run("storage-flush", || panic!("p3")).await;
    assert_eq!(
        escalations.load(Ordering::SeqCst),
        0,
        "3 panics are within 3"
    );
    second.run("storage-flush", || panic!("p4")).await;
    assert_eq!(
        escalations.load(Ordering::SeqCst),
        1,
        "the 4th panic counts the 3 from before the loop restarted"
    );
}

fn watchdog(
    max_restarts: u32,
    deadline: Duration,
) -> (
    MaintenanceWatchdog,
    Arc<Heartbeat>,
    Arc<SupervisionStatus>,
    Arc<AtomicU64>,
) {
    let heartbeat = Arc::new(Heartbeat::new());
    let status = Arc::new(SupervisionStatus::default());
    let escalations = Arc::new(AtomicU64::new(0));
    let watchdog = MaintenanceWatchdog::new(
        heartbeat.clone(),
        deadline,
        status.clone(),
        intensity(max_restarts),
        Arc::new(EscalationPolicy::Record(escalations.clone())),
    );
    (watchdog, heartbeat, status, escalations)
}

#[test]
fn a_hung_maintenance_loop_is_a_stall_per_deadline_and_escalates() {
    let (mut watchdog, heartbeat, status, escalations) = watchdog(2, Duration::from_secs(10));
    let t0 = Instant::now();
    heartbeat.beat_at(t0);

    watchdog.check(t0 + Duration::from_secs(9));
    assert!(status.impaired().is_empty(), "inside the deadline");

    watchdog.check(t0 + Duration::from_secs(21));
    assert_eq!(
        status.failures(Child::MaintenanceLoop, FailureKind::Stall),
        2,
        "two elapsed deadlines are two stalls"
    );
    let impaired = status.impaired();
    assert_eq!(impaired[0].0, "maintenance_loop");
    assert!(impaired[0].1.contains("watchdog deadline"), "{impaired:?}");
    watchdog.check(t0 + Duration::from_secs(22));
    assert_eq!(
        status.failures(Child::MaintenanceLoop, FailureKind::Stall),
        2,
        "the same deadline is not counted twice"
    );
    assert_eq!(escalations.load(Ordering::SeqCst), 0);

    watchdog.check(t0 + Duration::from_secs(30));
    assert_eq!(
        escalations.load(Ordering::SeqCst),
        1,
        "a third stall exceeds max_restarts=2"
    );
}

#[test]
fn a_maintenance_loop_that_beats_again_recovers() {
    let (mut watchdog, heartbeat, status, escalations) = watchdog(5, Duration::from_secs(10));
    let t0 = Instant::now();
    heartbeat.beat_at(t0);
    watchdog.check(t0 + Duration::from_secs(15));
    assert!(!status.impaired().is_empty());

    heartbeat.beat_at(t0 + Duration::from_secs(16));
    watchdog.check(t0 + Duration::from_secs(17));
    assert!(status.impaired().is_empty(), "the loop made progress");
    assert_eq!(escalations.load(Ordering::SeqCst), 0);
}

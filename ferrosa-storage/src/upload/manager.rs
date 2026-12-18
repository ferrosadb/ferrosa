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

//! Upload manager: async task that uploads SSTables to S3-compatible storage.
//!
//! Each upload and delete task runs inside its worker's panic boundary
//! (t_31e0929c): a panicking task fails that task (its caller's completion
//! channel gets `Err`), is counted in `ferrosa_storage_upload_task_panics_total`
//! and logged at ERROR, and its worker goes on to the next task. Before, the
//! panic ended the worker, the dispatcher stopped at its next send to it, and
//! every later `submit` failed with "upload channel closed".

use std::panic::AssertUnwindSafe;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use ferrosa_sstable::stored_checksums::StoredChecksumVerifier;
use futures::FutureExt;
use object_store::path::Path as ObjectPath;
use object_store::ObjectStore;
use parking_lot::Mutex;
use tokio::io::AsyncReadExt;
use tokio::sync::mpsc;

const S3_UPLOAD_PART_BYTES: usize = 8 * 1024 * 1024;
const DEFAULT_UPLOAD_WORKERS: usize = 8;
const DEFAULT_DELETE_WORKERS: usize = 2;

/// Local SSTable component file scheduled for upload.
#[derive(Debug, Clone)]
pub struct SstableComponentFile {
    /// Component filename, e.g. `1-Data.db`.
    pub name: String,
    /// Local path to read when the upload worker processes the task.
    pub path: PathBuf,
    /// Component size captured while scanning, used for manifest accounting.
    pub size_bytes: u64,
}

impl SstableComponentFile {
    pub fn new(name: impl Into<String>, path: impl Into<PathBuf>) -> Self {
        let path = path.into();
        let size_bytes = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        Self {
            name: name.into(),
            path,
            size_bytes,
        }
    }
}

/// SSTable component bytes scheduled for upload without rereading local files.
#[derive(Debug, Clone)]
pub struct SstableComponentBytes {
    /// Bare component name, e.g. `Data.db`.
    pub component: String,
    /// Component bytes captured from the SSTable writer output.
    pub data: Bytes,
}

impl SstableComponentBytes {
    pub fn new(component: impl Into<String>, data: Bytes) -> Self {
        Self {
            component: component.into(),
            data,
        }
    }

    pub fn size_bytes(&self) -> u64 {
        self.data.len() as u64
    }
}

/// A task to upload SSTable component files to object storage.
#[derive(Debug)]
pub enum UploadTask {
    /// Upload SSTable components.
    SSTable {
        /// Table identifier (e.g., "ks.table").
        table_id: String,
        /// SSTable identifier.
        sstable_id: String,
        /// Component files to read from disk when this task is processed.
        files: Vec<SstableComponentFile>,
        /// Notified when all component files have been uploaded successfully.
        ///
        /// `Some(tx)` causes the upload loop to send `Ok(())` after all files
        /// are written to S3, or `Err(message)` if any PUT fails.  The caller
        /// awaits the paired `Receiver` before updating the manifest, closing
        /// the crash window where the manifest could be updated before S3
        /// confirms the upload.
        ///
        /// `None` = fire-and-forget.
        on_complete: Option<tokio::sync::oneshot::Sender<Result<(), String>>>,
    },
    /// Upload SSTable components already held in memory.
    SSTableBytes {
        /// Table identifier (e.g., "ks.table").
        table_id: String,
        /// SSTable identifier.
        sstable_id: String,
        /// Component bytes to PUT directly to object storage.
        files: Vec<SstableComponentBytes>,
        /// Notified when all component files have been uploaded successfully.
        on_complete: Option<tokio::sync::oneshot::Sender<Result<(), String>>>,
    },
    /// Delete SSTable component files from object storage after a grace period.
    ///
    /// Sleeps for `grace_period` before issuing DELETE requests, allowing
    /// in-flight reads that hold a reference to the SSTable to complete.
    /// 404 / NotFound responses are treated as success (idempotent).
    DeleteSSTable {
        /// Table identifier (e.g., "ks.table").
        table_id: String,
        /// SSTable identifier to delete.
        sstable_id: String,
        /// How long to wait before issuing DELETE requests.
        grace_period: Duration,
        /// Notified when all component DELETE requests have completed.
        ///
        /// `Some(tx)` sends `Ok(())` on success or `Err(message)` on failure.
        /// `None` = fire-and-forget.
        on_complete: Option<tokio::sync::oneshot::Sender<Result<(), String>>>,
    },
    /// Upload index files for an SSTable.
    IndexFiles {
        /// Table identifier (e.g., "ks.table").
        table_id: String,
        /// SSTable identifier that the index was built from.
        sstable_id: String,
        /// Index component files: (component_name, data).
        files: Vec<(String, Bytes)>,
    },
    /// Upload a commit log segment for PITR archiving.
    CommitLogSegment {
        /// Segment ID (used for the S3 key).
        segment_id: u64,
        /// Raw segment file bytes.
        data: Bytes,
        /// Pre-computed SHA-256 hex digest (stored in manifest, not validated here).
        sha256: String,
    },
    /// Shutdown signal.
    Shutdown,
}

impl UploadTask {
    fn counts_toward_queue_depth(&self) -> bool {
        !matches!(self, Self::Shutdown)
    }

    /// Stable label for logs.
    fn kind(&self) -> &'static str {
        match self {
            Self::SSTable { .. } => "sstable",
            Self::SSTableBytes { .. } => "sstable_bytes",
            Self::DeleteSSTable { .. } => "delete_sstable",
            Self::IndexFiles { .. } => "index_files",
            Self::CommitLogSegment { .. } => "commitlog_segment",
            Self::Shutdown => "shutdown",
        }
    }

    /// The caller waiting for this task's outcome, if any.
    fn into_on_complete(self) -> Option<CompletionSender> {
        match self {
            Self::SSTable { on_complete, .. }
            | Self::SSTableBytes { on_complete, .. }
            | Self::DeleteSSTable { on_complete, .. } => on_complete,
            Self::IndexFiles { .. } | Self::CommitLogSegment { .. } | Self::Shutdown => None,
        }
    }
}

/// Answer a task the stopped dispatcher will never hand to a worker.
fn refuse_task(task: UploadTask) {
    if !task.counts_toward_queue_depth() {
        return;
    }
    crate::metrics::dec_upload_queue_depth();
    tracing::warn!(
        task = task.kind(),
        "upload dispatcher stopped before this task ran; it was not uploaded"
    );
    Completion(task.into_on_complete())
        .finish(Err("upload dispatcher stopped before this task ran".into()));
}

/// Refuse everything still queued, and everything a submitter that already had
/// its queue slot posts from now on. Dropping the receiver instead drains the
/// queue once: a task posted just after stays there, unanswered, for as long as
/// the manager holds its sender (t_f6b0eade).
async fn refuse_late_tasks(mut rx: mpsc::Receiver<UploadTask>) {
    rx.close();
    while let Some(task) = rx.recv().await {
        refuse_task(task);
    }
}

type CompletionSender = tokio::sync::oneshot::Sender<Result<(), String>>;

/// An upload's completion channel that cannot be left unanswered: dropped
/// without [`finish`](Self::finish) (the task panicked mid-upload), it sends
/// `Err` so the caller does not mistake the silence for anything else.
///
/// A send to a receiver that is gone is not an error: the caller timed out or
/// stopped waiting, and the outcome is already logged here.
struct Completion(Option<CompletionSender>);

impl Completion {
    fn finish(mut self, result: Result<(), String>) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(result);
        }
    }
}

impl Drop for Completion {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(Err(
                "upload task ended without reporting; its worker panicked".to_string(),
            ));
        }
    }
}

/// The text of a panic payload.
fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|s| (*s).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "non-string panic payload".to_string())
}

enum DeleteTask {
    SSTable {
        table_id: String,
        sstable_id: String,
        grace_period: Duration,
        on_complete: Option<tokio::sync::oneshot::Sender<Result<(), String>>>,
    },
}

enum DeleteReadyTask {
    SSTable {
        table_id: String,
        sstable_id: String,
        on_complete: Option<tokio::sync::oneshot::Sender<Result<(), String>>>,
    },
}

async fn send_delete_to_worker(
    worker_txs: Arc<Vec<mpsc::Sender<DeleteReadyTask>>>,
    cursor: Arc<AtomicUsize>,
    task: DeleteReadyTask,
) {
    if worker_txs.is_empty() {
        if let DeleteReadyTask::SSTable {
            on_complete: Some(tx),
            ..
        } = task
        {
            let _ = tx.send(Err("delete worker pool stopped".into()));
        }
        return;
    }

    let idx = cursor.fetch_add(1, Ordering::Relaxed) % worker_txs.len();
    if let Err(e) = worker_txs[idx].send(task).await {
        let DeleteReadyTask::SSTable {
            on_complete: Some(tx),
            ..
        } = e.0
        else {
            return;
        };
        let _ = tx.send(Err("delete worker stopped".into()));
    }
}

/// Manages async uploads to S3-compatible storage.
///
/// Runs as a spawned tokio task on the caller-provided runtime handle.
/// Backpressure is provided by the bounded channel: when the queue is full,
/// `submit()` blocks until a slot opens.
pub struct UploadManager {
    task_tx: mpsc::Sender<UploadTask>,
    dispatcher_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
    handles: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    delete_scheduler_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
    delete_handles: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl UploadManager {
    /// Creates a new upload manager and spawns its background task.
    pub fn new(
        store: Arc<dyn ObjectStore>,
        prefix: String,
        queue_depth: usize,
        runtime: &tokio::runtime::Handle,
    ) -> Self {
        Self::new_with_pools(
            store,
            prefix,
            queue_depth,
            DEFAULT_UPLOAD_WORKERS,
            DEFAULT_DELETE_WORKERS,
            runtime,
        )
    }

    /// Creates a new upload manager with explicit upload and delete pool sizes.
    pub fn new_with_pools(
        store: Arc<dyn ObjectStore>,
        prefix: String,
        queue_depth: usize,
        upload_workers: usize,
        delete_workers: usize,
        runtime: &tokio::runtime::Handle,
    ) -> Self {
        let upload_workers = upload_workers.max(1);
        let delete_workers = delete_workers.max(1);
        let queue_depth = queue_depth.max(1);
        let (tx, mut rx) = mpsc::channel::<UploadTask>(queue_depth);
        let (delete_tx, mut delete_rx) =
            mpsc::channel::<DeleteTask>(queue_depth.max(delete_workers));

        let mut delete_handles = Vec::with_capacity(delete_workers);
        let mut delete_worker_txs = Vec::with_capacity(delete_workers);
        for worker_id in 0..delete_workers {
            let store = Arc::clone(&store);
            let prefix = prefix.clone();
            let (worker_tx, mut worker_rx) = mpsc::channel::<DeleteReadyTask>(1);
            delete_worker_txs.push(worker_tx);
            delete_handles.push(runtime.spawn(async move {
                while let Some(task) = worker_rx.recv().await {
                    let DeleteReadyTask::SSTable {
                        table_id,
                        sstable_id,
                        on_complete,
                    } = task;
                    let completion = Completion(on_complete);
                    let outcome = AssertUnwindSafe(Self::delete_sstable_after_grace(
                        &store,
                        &prefix,
                        &table_id,
                        &sstable_id,
                        Duration::ZERO,
                    ))
                    .catch_unwind()
                    .await;
                    match outcome {
                        Ok(result) => completion.finish(result),
                        Err(payload) => {
                            crate::metrics::inc_upload_task_panics();
                            let message = panic_message(payload.as_ref());
                            tracing::error!(
                                worker_id,
                                table_id,
                                sstable_id,
                                panic = %message,
                                "object-store delete panicked; its caller was told it failed and \
                                 the worker continues with the next task"
                            );
                            completion.finish(Err(format!("delete panicked: {message}")));
                        }
                    }
                }
                tracing::debug!(worker_id, "upload delete worker stopped");
            }));
        }
        let delete_worker_txs = Arc::new(delete_worker_txs);
        let delete_cursor = Arc::new(AtomicUsize::new(0));
        let delete_scheduler_runtime = runtime.clone();
        let delete_scheduler_handle = {
            let delete_worker_txs = Arc::clone(&delete_worker_txs);
            let delete_cursor = Arc::clone(&delete_cursor);
            runtime.spawn(async move {
                while let Some(task) = delete_rx.recv().await {
                    let DeleteTask::SSTable {
                        table_id,
                        sstable_id,
                        grace_period,
                        on_complete,
                    } = task;
                    let ready = DeleteReadyTask::SSTable {
                        table_id,
                        sstable_id,
                        on_complete,
                    };
                    if grace_period.is_zero() {
                        send_delete_to_worker(
                            Arc::clone(&delete_worker_txs),
                            Arc::clone(&delete_cursor),
                            ready,
                        )
                        .await;
                    } else {
                        let delete_worker_txs = Arc::clone(&delete_worker_txs);
                        let delete_cursor = Arc::clone(&delete_cursor);
                        delete_scheduler_runtime.spawn(async move {
                            tokio::time::sleep(grace_period).await;
                            send_delete_to_worker(delete_worker_txs, delete_cursor, ready).await;
                        });
                    }
                }
                tracing::debug!("upload delete scheduler stopped");
            })
        };

        let mut handles = Vec::with_capacity(upload_workers);
        let mut worker_txs = Vec::with_capacity(upload_workers);
        for worker_id in 0..upload_workers {
            let store = Arc::clone(&store);
            let prefix = prefix.clone();
            let delete_tx = delete_tx.clone();
            let (worker_tx, mut worker_rx) = mpsc::channel::<UploadTask>(1);
            worker_txs.push(worker_tx);
            handles.push(runtime.spawn(async move {
                while let Some(task) = worker_rx.recv().await {
                    if matches!(task, UploadTask::Shutdown) {
                        break;
                    }
                    let task_start = Instant::now();
                    let kind = task.kind();
                    // One task's panic is that task's failure, not the
                    // worker's: before, it ended this loop, the dispatcher's
                    // next send to it failed, and the dispatcher stopped,
                    // closing the whole write-behind pipeline (t_31e0929c).
                    // The task's completion guard reports the failure to its
                    // caller while the panic unwinds.
                    let outcome =
                        AssertUnwindSafe(Self::process_task(&store, &prefix, &delete_tx, task))
                            .catch_unwind()
                            .await;
                    if let Err(payload) = outcome {
                        crate::metrics::inc_upload_task_panics();
                        tracing::error!(
                            worker_id,
                            task = kind,
                            panic = %panic_message(payload.as_ref()),
                            "upload task panicked; its caller was told it failed and the worker \
                             continues with the next task"
                        );
                    }
                    crate::metrics::observe_upload_task(task_start.elapsed());
                    crate::metrics::dec_upload_queue_depth();
                }
                tracing::debug!(worker_id, "upload worker stopped");
            }));
        }
        let dispatcher_handle = runtime.spawn(async move {
            let mut next_worker = 0usize;
            while let Some(task) = rx.recv().await {
                if matches!(task, UploadTask::Shutdown) {
                    for worker_tx in &worker_txs {
                        let _ = worker_tx.send(UploadTask::Shutdown).await;
                    }
                    break;
                }

                if worker_txs.is_empty() {
                    break;
                }

                let idx = next_worker % worker_txs.len();
                next_worker = next_worker.wrapping_add(1);
                if let Err(unsent) = worker_txs[idx].send(task).await {
                    // A worker ends only on Shutdown; tasks no longer panic
                    // it to death. If one is gone anyway, say so loudly: every
                    // later submit fails with "upload channel closed".
                    tracing::error!(
                        worker = idx,
                        "upload worker is gone; the upload dispatcher stops and the \
                         write-behind pipeline is closed"
                    );
                    refuse_task(unsent.0);
                    break;
                }
            }
            refuse_late_tasks(rx).await;
            tracing::debug!("upload dispatcher stopped");
        });

        Self {
            task_tx: tx,
            dispatcher_handle: Mutex::new(Some(dispatcher_handle)),
            handles: Mutex::new(handles),
            delete_scheduler_handle: Mutex::new(Some(delete_scheduler_handle)),
            delete_handles: Mutex::new(delete_handles),
        }
    }

    /// Submits an upload task. Blocks if the queue is full (backpressure).
    pub async fn submit(&self, task: UploadTask) -> ferrosa_common::Result<()> {
        let count_queue_depth = task.counts_toward_queue_depth();
        if count_queue_depth {
            crate::metrics::inc_upload_queue_depth();
        }
        let start = Instant::now();
        match self.task_tx.send(task).await {
            Ok(()) => {
                crate::metrics::observe_upload_phase(
                    crate::metrics::UploadPhase::SubmitWait,
                    start.elapsed(),
                );
                Ok(())
            }
            Err(_) => {
                if count_queue_depth {
                    crate::metrics::dec_upload_queue_depth();
                }
                Err(ferrosa_common::Error::InvalidFormat(
                    "upload channel closed".into(),
                ))
            }
        }
    }

    /// Attempts to submit an upload task without waiting for queue capacity.
    ///
    /// Startup crash-recovery paths use this to avoid blocking listener binding
    /// behind slow object-store uploads. Failed submissions leave their
    /// pending-log entries intact for a later retry.
    pub fn try_submit(&self, task: UploadTask) -> ferrosa_common::Result<()> {
        let count_queue_depth = task.counts_toward_queue_depth();
        if count_queue_depth {
            crate::metrics::inc_upload_queue_depth();
        }
        let start = Instant::now();
        match self.task_tx.try_send(task) {
            Ok(()) => {
                crate::metrics::observe_upload_phase(
                    crate::metrics::UploadPhase::SubmitWait,
                    start.elapsed(),
                );
                Ok(())
            }
            Err(e) => {
                if count_queue_depth {
                    crate::metrics::dec_upload_queue_depth();
                }
                match e {
                    mpsc::error::TrySendError::Full(_) => Err(
                        ferrosa_common::Error::InvalidFormat("upload queue full".into()),
                    ),
                    mpsc::error::TrySendError::Closed(_) => Err(
                        ferrosa_common::Error::InvalidFormat("upload channel closed".into()),
                    ),
                }
            }
        }
    }

    /// Process one upload task. Runs inside the worker's panic boundary.
    async fn process_task(
        store: &Arc<dyn ObjectStore>,
        prefix: &str,
        delete_tx: &mpsc::Sender<DeleteTask>,
        task: UploadTask,
    ) {
        let prefix = prefix.to_string();
        match task {
            UploadTask::SSTable {
                table_id,
                sstable_id,
                files,
                on_complete,
            } => {
                let completion = Completion(on_complete);
                // Distribute across 256 S3 prefixes for parallelism.
                // S3 partitions by prefix — using the first 2 hex chars
                // of a hash of the sstable_id gives even distribution
                // and avoids the 3,500 PUT/s per-prefix limit.
                let hex_prefix = hex_prefix_for(&sstable_id);
                let mut upload_err: Option<String> = None;
                // Data.db goes first: it is the component whose stored bytes
                // are checked against the writer's checksums as they are read
                // for the upload, and a refusal must come before any other
                // component of the generation reaches the store.
                let data_name = format!("{sstable_id}-Data.db");
                let mut files = files;
                files.sort_by_key(|file| file.name != data_name);
                for file in files {
                    // `name` is already in `{sstable_id}-{component}` form
                    // (e.g. "1-Data.db"). Strip the id prefix to get the bare
                    // component name so we can route through the shared key
                    // constructor and guarantee upload/download alignment.
                    let component = file
                        .name
                        .strip_prefix(&format!("{sstable_id}-"))
                        .unwrap_or(&file.name);
                    let path =
                        sstable_object_key(&prefix, &hex_prefix, &table_id, &sstable_id, component);
                    let verify_as = (file.name == data_name).then_some(sstable_id.as_str());
                    match Self::put_file_with_retry(store.as_ref(), &path, &file.path, verify_as, 5)
                        .await
                    {
                        Ok(()) => {}
                        Err(UploadFileError::Corrupt(detail)) => {
                            // Stored bytes disagree with the checksums the
                            // writer computed. Nothing of this generation is
                            // uploaded: the caller quarantines it and keeps
                            // the commit log that can rebuild it.
                            let msg = format!(
                                "{UPLOAD_CORRUPT_PREFIX} {}: {detail}",
                                file.path.display()
                            );
                            tracing_or_eprintln(msg.clone());
                            crate::metrics::observe_upload_verification(false, 0);
                            upload_err = Some(msg);
                            break;
                        }
                        Err(UploadFileError::Missing) => {
                            // The SSTable was compacted away (or
                            // explicitly deleted) between the scan that
                            // produced `files` and this read. Not a real
                            // upload error — the compacted output is the
                            // authoritative copy and will be uploaded
                            // separately. Mark the task as "compacted
                            // away" so the caller doesn't add it to the
                            // manifest, but don't surface a tracing
                            // ERROR for a benign race.
                            let msg = format!(
                                "skipped: source compacted away before upload \
                                 ({path}: {})",
                                file.path.display()
                            );
                            tracing::info!(
                                path = %file.path.display(),
                                "s3 upload skipped — SSTable file compacted away before upload"
                            );
                            if upload_err.is_none() {
                                upload_err = Some(msg);
                            }
                        }
                        Err(UploadFileError::Read(e)) => {
                            let msg = format!(
                                "upload failed for {path}: failed to read {}: {e}",
                                file.path.display()
                            );
                            tracing_or_eprintln(msg.clone());
                            if upload_err.is_none() {
                                upload_err = Some(msg);
                            }
                        }
                        Err(UploadFileError::Store(e)) => {
                            let msg = format!("upload failed for {path}: {e}");
                            tracing_or_eprintln(msg.clone());
                            // Record first error; continue so all files are attempted.
                            if upload_err.is_none() {
                                upload_err = Some(msg);
                            }
                        }
                    }
                }
                // Notify caller of upload outcome when a completion channel
                // was provided. See `Completion` for a dropped receiver.
                completion.finish(match upload_err {
                    None => Ok(()),
                    Some(msg) => Err(msg),
                });
            }
            UploadTask::SSTableBytes {
                table_id,
                sstable_id,
                files,
                on_complete,
            } => {
                let completion = Completion(on_complete);
                let hex_prefix = hex_prefix_for(&sstable_id);
                let mut upload_err: Option<String> = None;
                for file in files {
                    let path = sstable_object_key(
                        &prefix,
                        &hex_prefix,
                        &table_id,
                        &sstable_id,
                        &file.component,
                    );
                    if let Err(e) =
                        Self::put_component_bytes_with_retry(store.as_ref(), &path, file.data, 5)
                            .await
                    {
                        let msg = format!("upload failed for {path}: {e}");
                        tracing_or_eprintln(msg.clone());
                        if upload_err.is_none() {
                            upload_err = Some(msg);
                        }
                    }
                }
                completion.finish(match upload_err {
                    None => Ok(()),
                    Some(msg) => Err(msg),
                });
            }
            UploadTask::DeleteSSTable {
                table_id,
                sstable_id,
                grace_period,
                on_complete,
            } => {
                let task = DeleteTask::SSTable {
                    table_id,
                    sstable_id,
                    grace_period,
                    on_complete,
                };
                if let Err(e) = delete_tx.send(task).await {
                    let DeleteTask::SSTable { on_complete, .. } = e.0;
                    if let Some(tx) = on_complete {
                        let _ = tx.send(Err("delete channel closed".into()));
                    }
                    tracing_or_eprintln("delete channel closed".to_string());
                }
            }
            UploadTask::IndexFiles {
                table_id,
                sstable_id,
                files,
            } => {
                // Use the same S3 prefix distribution as SSTables.
                let hex_prefix = hex_prefix_for(&sstable_id);
                for (name, data) in files {
                    let path = ObjectPath::from(format!(
                        "{prefix}/{hex_prefix}/{table_id}/{sstable_id}/{name}"
                    ));
                    if let Err(e) =
                        Self::put_with_retry(store.as_ref(), &path, data.clone(), 5).await
                    {
                        tracing_or_eprintln(format!("index upload failed for {path}: {e}"));
                    }
                }
            }
            UploadTask::CommitLogSegment {
                segment_id,
                data,
                sha256: _,
            } => {
                let hex = hex_prefix_for(&segment_id.to_string());
                let path =
                    ObjectPath::from(format!("{prefix}/commitlog-archive/{hex}/{segment_id}.log"));
                if let Err(e) = Self::put_with_retry(store.as_ref(), &path, data.clone(), 5).await {
                    tracing_or_eprintln(format!("commitlog segment upload failed for {path}: {e}"));
                }
            }
            UploadTask::Shutdown => {}
        }
    }

    /// Shuts down the upload manager, draining the queue.
    pub async fn shutdown(&self) {
        let _ = self.task_tx.send(UploadTask::Shutdown).await;
        let dispatcher_handle = { self.dispatcher_handle.lock().take() };
        if let Some(handle) = dispatcher_handle {
            let _ = handle.await;
        }
        let handles = self.handles.lock().drain(..).collect::<Vec<_>>();
        for handle in handles {
            let _ = handle.await;
        }
        let delete_scheduler_handle = { self.delete_scheduler_handle.lock().take() };
        if let Some(handle) = delete_scheduler_handle {
            handle.abort();
            let _ = handle.await;
        }
        let delete_handles = self.delete_handles.lock().drain(..).collect::<Vec<_>>();
        for handle in delete_handles {
            handle.abort();
            let _ = handle.await;
        }
    }

    /// What still needs an SSTable that is due for deletion: a snapshot that
    /// lists it (deleting the snapshot releases it), or the live manifest.
    ///
    /// Asked after the grace period, so a snapshot taken meanwhile counts. If
    /// it cannot be answered the file stays, and the error says so.
    async fn still_needed(
        store: &Arc<dyn ObjectStore>,
        prefix: &str,
        table_id: &str,
        sstable_id: &str,
    ) -> Result<Option<String>, String> {
        let kept = |e: ferrosa_common::Error| {
            let msg = format!("{table_id}/{sstable_id} kept, it may still be needed: {e}");
            tracing::error!(table = table_id, sstable = sstable_id, error = %e,
                "uploaded SSTable kept: cannot tell whether it is still needed");
            msg
        };
        let (live, _version) = crate::manifest::Manifest::load(store.as_ref(), prefix)
            .await
            .map_err(kept)?;
        let in_live_manifest = live
            .sstables
            .get(table_id)
            .is_some_and(|entries| entries.iter().any(|entry| entry.id == sstable_id));
        if in_live_manifest {
            return Ok(Some("the live manifest lists it".into()));
        }
        let listing = crate::snapshot::SnapshotManager::new(Arc::clone(store), prefix)
            .snapshot_listing(table_id, sstable_id)
            .await
            .map_err(kept)?;
        Ok(listing.map(|name| format!("snapshot '{name}' lists it")))
    }

    async fn delete_sstable_after_grace(
        store: &Arc<dyn ObjectStore>,
        prefix: &str,
        table_id: &str,
        sstable_id: &str,
        grace_period: Duration,
    ) -> Result<(), String> {
        tokio::time::sleep(grace_period).await;

        if let Some(reason) = Self::still_needed(store, prefix, table_id, sstable_id).await? {
            tracing::info!(
                table = table_id,
                sstable = sstable_id,
                reason,
                "uploaded SSTable kept: it is still needed"
            );
            return Ok(());
        }

        let hex_prefix = hex_prefix_for(sstable_id);
        let components = [
            "Data.db",
            "Partitions.db",
            "Rows.db",
            "Index.db",
            "Filter.db",
            "Statistics.db",
            "CompressionInfo.db",
            "Digest.crc32",
            "CRC.db",
            "TOC.txt",
        ];
        let mut delete_err: Option<String> = None;
        for component in &components {
            let path = sstable_object_key(prefix, &hex_prefix, table_id, sstable_id, component);
            match store.delete(&path).await {
                Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => {
                    let msg = format!("delete failed for {path}: {e}");
                    tracing_or_eprintln(msg.clone());
                    if delete_err.is_none() {
                        delete_err = Some(msg);
                    }
                }
            }
        }

        match delete_err {
            None => Ok(()),
            Some(msg) => Err(msg),
        }
    }

    /// Puts data to the object store with exponential backoff retry.
    async fn put_with_retry(
        store: &dyn ObjectStore,
        path: &ObjectPath,
        data: Bytes,
        max_retries: u32,
    ) -> Result<(), object_store::Error> {
        let mut delay = Duration::from_millis(100);

        for attempt in 0..=max_retries {
            match store.put(path, data.clone().into()).await {
                Ok(_) => return Ok(()),
                Err(e) if attempt < max_retries && is_transient(&e) => {
                    tokio::time::sleep(delay).await;
                    delay *= 2;
                }
                Err(e) => return Err(e),
            }
        }

        unreachable!()
    }

    async fn put_component_bytes_with_retry(
        store: &dyn ObjectStore,
        path: &ObjectPath,
        data: Bytes,
        max_retries: u32,
    ) -> Result<(), object_store::Error> {
        let size_bytes = data.len() as u64;
        let upload_start = Instant::now();
        let result = Self::put_with_retry(store, path, data, max_retries).await;
        crate::metrics::observe_upload_file(size_bytes, upload_start.elapsed());
        result
    }

    /// Streams a local file into object storage without eagerly materializing
    /// large SSTable components.
    ///
    /// Large components use multipart upload. Small components intentionally use
    /// a normal PUT because S3 rejects multipart uploads whose only part is
    /// smaller than the 5 MiB minimum (`EntityTooSmall`).
    ///
    /// `verify_as` names the SSTable generation when `file_path` is its
    /// `Data.db`: the bytes read for the upload are then checked against the
    /// generation's stored checksums, and the object is not created (a
    /// multipart upload is aborted) if they disagree.
    async fn put_file_with_retry(
        store: &dyn ObjectStore,
        path: &ObjectPath,
        file_path: &std::path::Path,
        verify_as: Option<&str>,
        max_retries: u32,
    ) -> Result<(), UploadFileError> {
        let mut delay = Duration::from_millis(100);

        for attempt in 0..=max_retries {
            match Self::put_file_once(store, path, file_path, verify_as).await {
                Ok(()) => return Ok(()),
                Err(UploadFileError::Store(e)) if attempt < max_retries && is_transient(&e) => {
                    tokio::time::sleep(delay).await;
                    delay *= 2;
                }
                Err(e) => return Err(e),
            }
        }

        unreachable!()
    }

    /// The verifier for `Data.db` at `file_path` of generation `sstable_id`.
    fn data_verifier(
        file_path: &std::path::Path,
        sstable_id: &str,
        data_len: u64,
    ) -> Result<StoredChecksumVerifier, UploadFileError> {
        let dir = file_path.parent().unwrap_or(std::path::Path::new("."));
        StoredChecksumVerifier::for_generation(dir, sstable_id, data_len).map_err(|e| {
            // A checksum component that exists but cannot be read or parsed:
            // the upload fails rather than going out unverified.
            UploadFileError::Read(std::io::Error::other(format!(
                "cannot load the stored checksums of generation {sstable_id}: {e}"
            )))
        })
    }

    async fn put_file_once(
        store: &dyn ObjectStore,
        path: &ObjectPath,
        file_path: &std::path::Path,
        verify_as: Option<&str>,
    ) -> Result<(), UploadFileError> {
        let metadata = tokio::fs::metadata(file_path)
            .await
            .map_err(|e| match e.kind() {
                std::io::ErrorKind::NotFound => UploadFileError::Missing,
                _ => UploadFileError::Read(e),
            })?;
        let mut file = tokio::fs::File::open(file_path)
            .await
            .map_err(|e| match e.kind() {
                std::io::ErrorKind::NotFound => UploadFileError::Missing,
                _ => UploadFileError::Read(e),
            })?;

        let mut verifier = match verify_as {
            Some(sstable_id) => Some(Self::data_verifier(file_path, sstable_id, metadata.len())?),
            None => None,
        };

        let upload_start = Instant::now();
        let result = if metadata.len() < S3_UPLOAD_PART_BYTES as u64 {
            let mut data = Vec::with_capacity(metadata.len() as usize);
            file.read_to_end(&mut data)
                .await
                .map_err(UploadFileError::Read)?;
            // Checked before the PUT: a mismatch creates no object.
            if let Some(mut verifier) = verifier.take() {
                verifier
                    .update(&data)
                    .map_err(|e| UploadFileError::Corrupt(e.to_string()))?;
                Self::finish_verification(verifier, file_path)?;
            }
            store
                .put(path, Bytes::from(data).into())
                .await
                .map(|_| ())
                .map_err(UploadFileError::Store)
        } else {
            Self::put_reader_multipart_once(store, path, &mut file, verifier.take(), file_path)
                .await
        };

        crate::metrics::observe_upload_file(metadata.len(), upload_start.elapsed());
        result
    }

    /// Close a verification pass: every chunk matched, now the digest.
    fn finish_verification(
        verifier: StoredChecksumVerifier,
        file_path: &std::path::Path,
    ) -> Result<(), UploadFileError> {
        let report = verifier
            .finish()
            .map_err(|e| UploadFileError::Corrupt(e.to_string()))?;
        crate::metrics::observe_upload_verification(true, report.bytes);
        if !report.verified_anything() {
            tracing::warn!(
                path = %file_path.display(),
                "s3 upload: this SSTable carries no chunk checksums and no digest; it is \
                 uploaded UNVERIFIED"
            );
        }
        Ok(())
    }

    /// Abort a multipart upload that must not complete.
    async fn abort_multipart(upload: &mut dyn object_store::MultipartUpload, path: &ObjectPath) {
        if let Err(abort_err) = upload.abort().await {
            tracing::warn!(
                path = %path,
                error = %abort_err,
                "could not abort a failed multipart upload"
            );
        }
    }

    async fn put_reader_multipart_once<R>(
        store: &dyn ObjectStore,
        path: &ObjectPath,
        reader: &mut R,
        mut verifier: Option<StoredChecksumVerifier>,
        file_path: &std::path::Path,
    ) -> Result<(), UploadFileError>
    where
        R: tokio::io::AsyncRead + Unpin,
    {
        let mut upload = store
            .put_multipart(path)
            .await
            .map_err(UploadFileError::Store)?;

        loop {
            // Each part is read straight into a Vec sized for it and handed
            // to the store as `Bytes` without a copy. (The earlier shape
            // zero-filled one part-sized buffer and then copied every part out
            // of it.) `take` bounds the read to one part and `read_to_end`
            // coalesces short reads, so only the final part can be short.
            let mut part = Vec::with_capacity(S3_UPLOAD_PART_BYTES);
            let filled = (&mut *reader)
                .take(S3_UPLOAD_PART_BYTES as u64)
                .read_to_end(&mut part)
                .await
                .map_err(UploadFileError::Read)?;

            if filled == 0 {
                break;
            }

            // Each part is checked before it is sent, so a refused chunk
            // never reaches the store.
            if let Some(verifier) = verifier.as_mut() {
                if let Err(e) = verifier.update(&part) {
                    Self::abort_multipart(upload.as_mut(), path).await;
                    return Err(UploadFileError::Corrupt(e.to_string()));
                }
            }

            if let Err(e) = upload.put_part(Bytes::from(part).into()).await {
                Self::abort_multipart(upload.as_mut(), path).await;
                return Err(UploadFileError::Store(e));
            }

            if filled < S3_UPLOAD_PART_BYTES {
                break;
            }
        }

        // The whole-file digest is compared before the upload is completed:
        // an object exists only for bytes that passed every check.
        if let Some(verifier) = verifier {
            if let Err(e) = Self::finish_verification(verifier, file_path) {
                Self::abort_multipart(upload.as_mut(), path).await;
                return Err(e);
            }
        }

        upload
            .complete()
            .await
            .map(|_| ())
            .map_err(UploadFileError::Store)
    }
}

/// First words of the completion error for an SSTable whose stored bytes
/// failed a checksum while being read for upload. The completion channel
/// carries a string, so callers recognise the case with
/// [`is_corrupt_upload_error`].
pub const UPLOAD_CORRUPT_PREFIX: &str = "corrupt local SSTable, not uploaded:";

/// Whether an upload completion error says the local SSTable is corrupt.
pub fn is_corrupt_upload_error(message: &str) -> bool {
    message.starts_with(UPLOAD_CORRUPT_PREFIX)
}

#[derive(Debug)]
enum UploadFileError {
    Missing,
    Read(std::io::Error),
    Store(object_store::Error),
    /// Stored bytes disagree with the SSTable's own checksums.
    Corrupt(String),
}

impl std::fmt::Display for UploadFileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Missing => write!(f, "source file disappeared before upload"),
            Self::Corrupt(detail) => write!(f, "{detail}"),
            Self::Read(e) => write!(f, "{e}"),
            Self::Store(e) => write!(f, "{e}"),
        }
    }
}

/// Compute a 2-character hex prefix from an SSTable ID for S3 key distribution.
///
/// Uses a simple hash (FNV-1a inspired) of the ID string to get even
/// distribution across 256 buckets. This avoids S3's per-prefix
/// throughput limits (3,500 PUT/s, 5,500 GET/s per partition).
pub fn hex_prefix_for(sstable_id: &str) -> String {
    let mut hash: u8 = 0;
    for byte in sstable_id.as_bytes() {
        hash = hash.wrapping_mul(31).wrapping_add(*byte);
    }
    format!("{hash:02x}")
}

/// Build the canonical S3 object key for a single SSTable component file.
///
/// This is the **single source of truth** for the path format used by both
/// upload and download.  The key format is:
///
/// ```text
/// {prefix}/{hex}/{table_id}/{sstable_id}/{sstable_id}-{component}
/// ```
///
/// The `{sstable_id}-` prefix on the filename mirrors how the component files
/// are stored locally (e.g. `1-Data.db`), ensuring upload and download
/// paths are always identical.
pub fn sstable_object_key(
    prefix: &str,
    hex: &str,
    table_id: &str,
    sstable_id: &str,
    component: &str,
) -> ObjectPath {
    ObjectPath::from(format!(
        "{prefix}/{hex}/{table_id}/{sstable_id}/{sstable_id}-{component}"
    ))
}

/// Returns true for transient errors that should be retried.
fn is_transient(err: &object_store::Error) -> bool {
    matches!(
        err,
        object_store::Error::Generic { .. } | object_store::Error::Precondition { .. }
    )
}

/// Log helper for upload manager messages.
fn tracing_or_eprintln(msg: String) {
    tracing::info!("{}", msg);
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll};
    use tokio::io::ReadBuf;
    use tokio::sync::Notify;

    fn make_runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    #[test]
    fn hex_prefix_is_two_chars() {
        for id in ["1", "42", "abc123", "gen99-seq7", ""] {
            let prefix = hex_prefix_for(id);
            assert_eq!(prefix.len(), 2, "prefix for '{id}' should be 2 chars");
            assert!(
                prefix.chars().all(|c| c.is_ascii_hexdigit()),
                "prefix for '{id}' should be hex"
            );
        }
    }

    #[test]
    fn hex_prefix_distributes_across_buckets() {
        use std::collections::HashSet;
        let prefixes: HashSet<String> = (0..1000)
            .map(|i| hex_prefix_for(&format!("gen{i}")))
            .collect();
        // 1000 unique IDs should produce at least 50 distinct prefixes
        assert!(
            prefixes.len() >= 50,
            "expected >=50 distinct prefixes, got {}",
            prefixes.len()
        );
    }

    #[test]
    fn upload_round_trip() {
        let rt = make_runtime();
        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let component_path = dir.path().join("abc123-Data.db");
            std::fs::write(&component_path, b"hello sstable data").unwrap();
            let store = Arc::new(InMemory::new());
            let manager = UploadManager::new(
                Arc::clone(&store) as Arc<dyn ObjectStore>,
                "test".into(),
                16,
                &tokio::runtime::Handle::current(),
            );

            manager
                .submit(UploadTask::SSTable {
                    table_id: "ks.table".into(),
                    sstable_id: "abc123".into(),
                    files: vec![SstableComponentFile::new("abc123-Data.db", component_path)],
                    on_complete: None,
                })
                .await
                .unwrap();

            manager.shutdown().await;

            // Verify the file is in the store at the canonical path.
            // The upload manager strips the sstable_id prefix from the filename
            // and routes through sstable_object_key, so the S3 key is:
            //   {prefix}/{hex}/{table_id}/{sstable_id}/{sstable_id}-{component}
            let hex = hex_prefix_for("abc123");
            let path = sstable_object_key("test", &hex, "ks.table", "abc123", "Data.db");
            let result = store.get(&path).await.unwrap();
            let bytes = result.bytes().await.unwrap();
            assert_eq!(bytes.as_ref(), b"hello sstable data");
        });
    }

    /// Durability guarantee for the local `file://` backend: a flushed SSTable
    /// uploaded through the normal upload pipeline lands as a real file under
    /// the local store directory and survives reopening the store (i.e. a
    /// process restart). This is the fix for silent data loss when no object
    /// store was configured.
    #[test]
    fn flushed_sstable_is_durable_on_local_backend() {
        let rt = make_runtime();
        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let store_dir = dir.path().join("objstore");
            let component_path = dir.path().join("abc123-Data.db");
            std::fs::write(&component_path, b"flushed sstable bytes").unwrap();

            // Build the durable local backend via ObjectStoreConfig.
            let config = crate::upload::ObjectStoreConfig {
                local_path: Some(store_dir.clone()),
                ..crate::upload::ObjectStoreConfig::test_config()
            };
            assert!(config.is_local());
            let store: Arc<dyn ObjectStore> = Arc::from(config.build_object_store().unwrap());

            let manager = UploadManager::new(
                Arc::clone(&store),
                "test".into(),
                16,
                &tokio::runtime::Handle::current(),
            );
            manager
                .submit(UploadTask::SSTable {
                    table_id: "ks.table".into(),
                    sstable_id: "abc123".into(),
                    files: vec![SstableComponentFile::new("abc123-Data.db", component_path)],
                    on_complete: None,
                })
                .await
                .unwrap();
            manager.shutdown().await;

            let hex = hex_prefix_for("abc123");
            let path = sstable_object_key("test", &hex, "ks.table", "abc123", "Data.db");

            // Present via the live store handle.
            let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
            assert_eq!(bytes.as_ref(), b"flushed sstable bytes");

            // Durable: a freshly opened store over the same dir still has it
            // (simulates a restart reattaching to the local store).
            let reopened =
                object_store::local::LocalFileSystem::new_with_prefix(&store_dir).unwrap();
            let durable = reopened.get(&path).await.unwrap().bytes().await.unwrap();
            assert_eq!(durable.as_ref(), b"flushed sstable bytes");
        });
    }

    /// A multipart-sized upload (> the 8 MiB part threshold) lands durably on
    /// the local backend. `put_multipart` sets no attributes, so the
    /// LocalFileSystem multipart path is exercised without the NotImplemented
    /// attributes special-case — no fallback needed.
    #[test]
    fn multipart_sized_upload_is_durable_on_local_backend() {
        let rt = make_runtime();
        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let store_dir = dir.path().join("objstore");
            let component_path = dir.path().join("big-Data.db");

            // Larger than one part so the upload routes through put_multipart.
            let total_len = S3_UPLOAD_PART_BYTES + 4096;
            let data: Vec<u8> = (0..total_len).map(|i| (i % 251) as u8).collect();
            std::fs::write(&component_path, &data).unwrap();

            let config = crate::upload::ObjectStoreConfig {
                local_path: Some(store_dir.clone()),
                ..crate::upload::ObjectStoreConfig::test_config()
            };
            let store: Arc<dyn ObjectStore> = Arc::from(config.build_object_store().unwrap());

            let manager = UploadManager::new(
                Arc::clone(&store),
                "test".into(),
                16,
                &tokio::runtime::Handle::current(),
            );
            manager
                .submit(UploadTask::SSTable {
                    table_id: "ks.table".into(),
                    sstable_id: "big".into(),
                    files: vec![SstableComponentFile::new("big-Data.db", component_path)],
                    on_complete: None,
                })
                .await
                .unwrap();
            manager.shutdown().await;

            let hex = hex_prefix_for("big");
            let path = sstable_object_key("test", &hex, "ks.table", "big", "Data.db");

            let reopened =
                object_store::local::LocalFileSystem::new_with_prefix(&store_dir).unwrap();
            let durable = reopened.get(&path).await.unwrap().bytes().await.unwrap();
            assert_eq!(durable.len(), total_len);
            assert_eq!(durable.as_ref(), data.as_slice());
        });
    }

    /// A submit that had its queue slot when the dispatcher stopped, and posts
    /// just after, is told so. Dropping the receiver drains the queue once, so
    /// such a task stayed queued for as long as the manager lived and its
    /// caller waited forever (t_f6b0eade). One thread, so the stop has fully
    /// run by the time `closed()` returns here.
    #[tokio::test]
    async fn a_task_posted_just_after_the_dispatcher_stops_is_answered() {
        let manager = Arc::new(UploadManager::new(
            Arc::new(InMemory::new()) as Arc<dyn ObjectStore>,
            "late".into(),
            16,
            &tokio::runtime::Handle::current(),
        ));
        let sender = manager.task_tx.clone();
        let slot = sender.reserve().await.unwrap();
        let stopping = tokio::spawn({
            let manager = Arc::clone(&manager);
            async move { manager.shutdown().await }
        });
        sender.closed().await;

        let (tx, rx) = tokio::sync::oneshot::channel();
        slot.send(UploadTask::SSTableBytes {
            table_id: "ks.t".into(),
            sstable_id: "42".into(),
            files: Vec::new(),
            on_complete: Some(tx),
        });

        let answer = tokio::time::timeout(Duration::from_secs(5), rx)
            .await
            .expect("the caller of a task posted after the stop is still waiting")
            .expect("the task is refused, not dropped without a word");
        let refusal = answer.expect_err("nothing ran the upload");
        assert!(refusal.contains("stopped"), "{refusal}");
        stopping.await.unwrap();
    }

    #[test]
    fn upload_sstable_bytes_round_trip() {
        let rt = make_runtime();
        rt.block_on(async {
            let store = Arc::new(InMemory::new());
            let manager = UploadManager::new_with_pools(
                Arc::clone(&store) as Arc<dyn ObjectStore>,
                "direct".into(),
                16,
                2,
                1,
                &tokio::runtime::Handle::current(),
            );
            let (tx, rx) = tokio::sync::oneshot::channel::<Result<(), String>>();

            manager
                .submit(UploadTask::SSTableBytes {
                    table_id: "ks.t".into(),
                    sstable_id: "42".into(),
                    files: vec![
                        SstableComponentBytes::new("Data.db", Bytes::from_static(b"direct data")),
                        SstableComponentBytes::new("TOC.txt", Bytes::from_static(b"Data.db\n")),
                    ],
                    on_complete: Some(tx),
                })
                .await
                .unwrap();

            rx.await.unwrap().unwrap();
            manager.shutdown().await;

            let hex = hex_prefix_for("42");
            let path = sstable_object_key("direct", &hex, "ks.t", "42", "Data.db");
            let result = store.get(&path).await.unwrap();
            let bytes = result.bytes().await.unwrap();
            assert_eq!(bytes.as_ref(), b"direct data");
        });
    }

    #[test]
    fn multiple_components_uploaded() {
        let rt = make_runtime();
        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let components = [
                ("001-Data.db", b"data".as_slice()),
                ("001-Index.db", b"index".as_slice()),
                ("001-Filter.db", b"filter".as_slice()),
            ];
            for (name, data) in components {
                std::fs::write(dir.path().join(name), data).unwrap();
            }
            let store = Arc::new(InMemory::new());
            let manager = UploadManager::new(
                Arc::clone(&store) as Arc<dyn ObjectStore>,
                "pfx".into(),
                16,
                &tokio::runtime::Handle::current(),
            );

            manager
                .submit(UploadTask::SSTable {
                    table_id: "ks.t".into(),
                    sstable_id: "001".into(),
                    files: vec![
                        SstableComponentFile::new("001-Data.db", dir.path().join("001-Data.db")),
                        SstableComponentFile::new("001-Index.db", dir.path().join("001-Index.db")),
                        SstableComponentFile::new(
                            "001-Filter.db",
                            dir.path().join("001-Filter.db"),
                        ),
                    ],
                    on_complete: None,
                })
                .await
                .unwrap();

            manager.shutdown().await;

            let hex = hex_prefix_for("001");
            // Files submitted as "Data.db" etc. (without sstable_id prefix) are
            // stored via sstable_object_key, producing {id}-{component} in S3.
            for component in ["Data.db", "Index.db", "Filter.db"] {
                let path = sstable_object_key("pfx", &hex, "ks.t", "001", component);
                let result = store.get(&path).await.unwrap();
                assert!(!result.bytes().await.unwrap().is_empty());
            }
        });
    }

    #[test]
    fn sstable_upload_streams_file_through_multipart_not_single_memory_payload() {
        let rt = make_runtime();
        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let component_path = dir.path().join("stream-Data.db");
            let data = vec![0x5a; 9 * 1024 * 1024 + 17];
            std::fs::write(&component_path, &data).unwrap();

            let inner = Arc::new(InMemory::new());
            let store = Arc::new(RejectSinglePutStore::new(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ));
            let multipart_started = Arc::clone(&store.multipart_started);
            let manager = UploadManager::new(
                Arc::clone(&store) as Arc<dyn ObjectStore>,
                "pfx".into(),
                16,
                &tokio::runtime::Handle::current(),
            );
            let (tx, rx) = tokio::sync::oneshot::channel::<Result<(), String>>();

            manager
                .submit(UploadTask::SSTable {
                    table_id: "ks.t".into(),
                    sstable_id: "stream".into(),
                    files: vec![SstableComponentFile::new("stream-Data.db", &component_path)],
                    on_complete: Some(tx),
                })
                .await
                .unwrap();

            rx.await.unwrap().unwrap();
            manager.shutdown().await;

            assert_eq!(
                multipart_started.load(Ordering::SeqCst),
                1,
                "SSTable uploads must use multipart streaming from the local component file, not ObjectStore::put with one full-file Bytes payload"
            );
            let hex = hex_prefix_for("stream");
            let path = sstable_object_key("pfx", &hex, "ks.t", "stream", "Data.db");
            let result = inner.get(&path).await.unwrap();
            let bytes = result.bytes().await.unwrap();
            assert_eq!(bytes.len(), data.len());
            assert_eq!(&bytes[..32], &data[..32]);
        });
    }

    #[test]
    fn small_sstable_upload_uses_single_put_to_avoid_s3_entity_too_small() {
        let rt = make_runtime();
        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let component_path = dir.path().join("small-Data.db");
            let data = b"tiny sstable component";
            std::fs::write(&component_path, data).unwrap();

            let inner = Arc::new(InMemory::new());
            let store = Arc::new(RejectSinglePutStore::allow_single_put(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ));
            let multipart_started = Arc::clone(&store.multipart_started);
            let single_put_started = Arc::clone(&store.single_put_started);
            let manager = UploadManager::new(
                Arc::clone(&store) as Arc<dyn ObjectStore>,
                "pfx".into(),
                16,
                &tokio::runtime::Handle::current(),
            );
            let (tx, rx) = tokio::sync::oneshot::channel::<Result<(), String>>();

            manager
                .submit(UploadTask::SSTable {
                    table_id: "ks.t".into(),
                    sstable_id: "small".into(),
                    files: vec![SstableComponentFile::new("small-Data.db", &component_path)],
                    on_complete: Some(tx),
                })
                .await
                .unwrap();

            rx.await.unwrap().unwrap();
            manager.shutdown().await;

            assert_eq!(
                multipart_started.load(Ordering::SeqCst),
                0,
                "S3 rejects multipart uploads for objects below its minimum part size"
            );
            assert_eq!(single_put_started.load(Ordering::SeqCst), 1);
            let hex = hex_prefix_for("small");
            let path = sstable_object_key("pfx", &hex, "ks.t", "small", "Data.db");
            let result = inner.get(&path).await.unwrap();
            let bytes = result.bytes().await.unwrap();
            assert_eq!(bytes.as_ref(), data);
        });
    }

    #[test]
    fn medium_sstable_upload_uses_single_put_to_avoid_one_part_multipart_entity_too_small() {
        let rt = make_runtime();
        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let component_path = dir.path().join("medium-Data.db");
            let data = vec![0x6d; 6 * 1024 * 1024 + 17];
            std::fs::write(&component_path, &data).unwrap();

            let inner = Arc::new(InMemory::new());
            let store = Arc::new(RejectSinglePutStore::allow_single_put(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ));
            let multipart_started = Arc::clone(&store.multipart_started);
            let single_put_started = Arc::clone(&store.single_put_started);
            let manager = UploadManager::new(
                Arc::clone(&store) as Arc<dyn ObjectStore>,
                "pfx".into(),
                16,
                &tokio::runtime::Handle::current(),
            );
            let (tx, rx) = tokio::sync::oneshot::channel::<Result<(), String>>();

            manager
                .submit(UploadTask::SSTable {
                    table_id: "ks.t".into(),
                    sstable_id: "medium".into(),
                    files: vec![SstableComponentFile::new("medium-Data.db", &component_path)],
                    on_complete: Some(tx),
                })
                .await
                .unwrap();

            rx.await.unwrap().unwrap();
            manager.shutdown().await;

            assert_eq!(
                multipart_started.load(Ordering::SeqCst),
                0,
                "files smaller than the upload chunk size must not use one-part multipart upload"
            );
            assert_eq!(single_put_started.load(Ordering::SeqCst), 1);
            let hex = hex_prefix_for("medium");
            let path = sstable_object_key("pfx", &hex, "ks.t", "medium", "Data.db");
            let result = inner.get(&path).await.unwrap();
            let bytes = result.bytes().await.unwrap();
            assert_eq!(bytes.len(), data.len());
            assert_eq!(&bytes[..32], &data[..32]);
        });
    }

    #[test]
    fn multipart_upload_coalesces_short_file_reads_into_full_sized_non_final_parts() {
        let rt = make_runtime();
        rt.block_on(async {
            let part_sizes = Arc::new(std::sync::Mutex::new(Vec::new()));
            let store = PartSizeRecordingStore::new(Arc::clone(&part_sizes));
            let path = ObjectPath::from("pfx/large-Data.db");
            let total_len = S3_UPLOAD_PART_BYTES + 21_527;
            let mut reader = ShortRead::new(total_len, 128 * 1024);

            UploadManager::put_reader_multipart_once(
                &store,
                &path,
                &mut reader,
                None,
                std::path::Path::new("large-Data.db"),
            )
            .await
            .unwrap();

            let sizes = part_sizes.lock().unwrap().clone();
            assert_eq!(
                sizes,
                vec![S3_UPLOAD_PART_BYTES, 21_527],
                "short file reads must be coalesced so only the final multipart part is below the chunk size"
            );
        });
    }

    /// An uncompressed generation `gen` of `len` bytes in `dir`, with the
    /// `CRC.db` and `Digest.crc32` a writer would have left beside it.
    fn write_checksummed_generation(
        dir: &std::path::Path,
        gen: &str,
        len: usize,
    ) -> Vec<SstableComponentFile> {
        let mut state = 0x2545_F491_4F6C_DD1D_u64;
        let data: Vec<u8> = (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect();
        let components: [(&str, Vec<u8>); 3] = [
            (
                "CRC.db",
                ferrosa_sstable::checksum::compute_chunk_crc(&data, 64 * 1024),
            ),
            (
                "Digest.crc32",
                ferrosa_sstable::checksum::format_digest(ferrosa_sstable::checksum::digest_bytes(
                    &data,
                )),
            ),
            ("Data.db", data),
        ];
        // Data.db is listed last on purpose: the upload must still take it first.
        components
            .into_iter()
            .map(|(component, bytes)| {
                let name = format!("{gen}-{component}");
                let path = dir.join(&name);
                std::fs::write(&path, bytes).unwrap();
                SstableComponentFile::new(name, path)
            })
            .collect()
    }

    fn flip_byte(path: &std::path::Path, at: u64) {
        use std::os::unix::fs::FileExt;
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        let mut byte = [0_u8];
        file.read_exact_at(&mut byte, at).unwrap();
        byte[0] ^= 0x04;
        file.write_all_at(&byte, at).unwrap();
    }

    async fn upload_generation(
        store: Arc<dyn ObjectStore>,
        gen: &str,
        files: Vec<SstableComponentFile>,
    ) -> Result<(), String> {
        let manager =
            UploadManager::new(store, "pfx".into(), 16, &tokio::runtime::Handle::current());
        let (tx, rx) = tokio::sync::oneshot::channel::<Result<(), String>>();
        manager
            .submit(UploadTask::SSTable {
                table_id: "ks.t".into(),
                sstable_id: gen.into(),
                files,
                on_complete: Some(tx),
            })
            .await
            .unwrap();
        let outcome = rx.await.unwrap();
        manager.shutdown().await;
        outcome
    }

    async fn uploaded_objects(store: &InMemory) -> Vec<String> {
        use futures::TryStreamExt;
        let mut names: Vec<String> = store
            .list(None)
            .map_ok(|meta| meta.location.to_string())
            .try_collect()
            .await
            .unwrap();
        names.sort();
        names
    }

    /// Positive control for the two refusal tests: the same generation,
    /// untouched, uploads whole and its bytes are counted as verified.
    #[test]
    fn a_clean_generation_is_verified_as_it_is_read_and_uploaded() {
        let rt = make_runtime();
        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let len = S3_UPLOAD_PART_BYTES + 300_000;
            let files = write_checksummed_generation(dir.path(), "7", len);
            let store = Arc::new(InMemory::new());

            upload_generation(Arc::clone(&store) as Arc<dyn ObjectStore>, "7", files)
                .await
                .expect("a clean generation uploads");

            let objects = uploaded_objects(&store).await;
            assert_eq!(objects.len(), 3, "all three components: {objects:?}");
            let hex = hex_prefix_for("7");
            let path = sstable_object_key("pfx", &hex, "ks.t", "7", "Data.db");
            let stored = store.get(&path).await.unwrap().bytes().await.unwrap();
            assert_eq!(stored.len(), len);
        });
    }

    /// A byte flipped on disk after the writer finished is caught by the
    /// upload's own read. Nothing of the generation reaches the store.
    #[test]
    fn a_flipped_byte_is_caught_by_the_upload_read_and_nothing_is_uploaded() {
        let rt = make_runtime();
        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let files = write_checksummed_generation(dir.path(), "8", 400_000);
            flip_byte(&dir.path().join("8-Data.db"), 200_000);
            let store = Arc::new(InMemory::new());
            let refused_before = crate::metrics::upload_refused_corrupt_total();

            let error = upload_generation(Arc::clone(&store) as Arc<dyn ObjectStore>, "8", files)
                .await
                .expect_err("a corrupt generation must not upload");

            assert!(is_corrupt_upload_error(&error), "{error}");
            assert!(
                error.contains("chunk 3"),
                "byte 200000 is in the fourth 64 KiB chunk: {error}"
            );
            assert_eq!(uploaded_objects(&store).await, Vec::<String>::new());
            assert!(crate::metrics::upload_refused_corrupt_total() > refused_before);
        });
    }

    /// The same for a file large enough to go out in parts: the part holding
    /// the bad chunk is never sent and the multipart upload is aborted, so
    /// no object is created even though an earlier part was accepted.
    #[test]
    fn a_flipped_byte_in_a_later_part_aborts_the_multipart_upload() {
        let rt = make_runtime();
        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let len = S3_UPLOAD_PART_BYTES + 300_000;
            let files = write_checksummed_generation(dir.path(), "9", len);
            flip_byte(
                &dir.path().join("9-Data.db"),
                S3_UPLOAD_PART_BYTES as u64 + 100_000,
            );
            let store = Arc::new(InMemory::new());

            let error = upload_generation(Arc::clone(&store) as Arc<dyn ObjectStore>, "9", files)
                .await
                .expect_err("a corrupt generation must not upload");

            assert!(is_corrupt_upload_error(&error), "{error}");
            assert_eq!(uploaded_objects(&store).await, Vec::<String>::new());
        });
    }

    /// A checksum file that exists but cannot be parsed fails the upload. It
    /// is neither treated as "no checksums" nor reported as corruption of
    /// the data.
    #[test]
    fn an_unparseable_checksum_file_fails_the_upload_without_calling_the_data_corrupt() {
        let rt = make_runtime();
        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let files = write_checksummed_generation(dir.path(), "10", 100_000);
            std::fs::write(dir.path().join("10-Digest.crc32"), b"not-a-number").unwrap();
            let store = Arc::new(InMemory::new());

            let error = upload_generation(Arc::clone(&store) as Arc<dyn ObjectStore>, "10", files)
                .await
                .expect_err("an unverifiable upload must fail");

            assert!(!is_corrupt_upload_error(&error), "{error}");
            assert!(error.contains("stored checksums"), "{error}");
            let hex = hex_prefix_for("10");
            let data = sstable_object_key("pfx", &hex, "ks.t", "10", "Data.db");
            assert!(
                store.get(&data).await.is_err(),
                "Data.db must not be uploaded unverified"
            );
        });
    }

    #[test]
    fn queued_sstable_upload_reads_component_from_disk_when_processed() {
        let rt = make_runtime();
        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let first_path = dir.path().join("1-Data.db");
            let second_path = dir.path().join("2-Data.db");
            std::fs::write(&first_path, b"first").unwrap();
            std::fs::write(&second_path, b"original").unwrap();

            let inner = Arc::new(InMemory::new());
            let store = Arc::new(BlockingFirstPutStore::new(
                Arc::clone(&inner) as Arc<dyn ObjectStore>
            ));
            let first_put_started = Arc::clone(&store.first_put_started);
            let release_first_put = Arc::clone(&store.release_first_put);
            let manager = UploadManager::new(
                Arc::clone(&store) as Arc<dyn ObjectStore>,
                "pfx".into(),
                16,
                &tokio::runtime::Handle::current(),
            );

            manager
                .submit(UploadTask::SSTable {
                    table_id: "ks.t".into(),
                    sstable_id: "1".into(),
                    files: vec![SstableComponentFile::new("1-Data.db", first_path)],
                    on_complete: None,
                })
                .await
                .unwrap();

            first_put_started.notified().await;
            let (tx, rx) = tokio::sync::oneshot::channel::<Result<(), String>>();
            manager
                .submit(UploadTask::SSTable {
                    table_id: "ks.t".into(),
                    sstable_id: "2".into(),
                    files: vec![SstableComponentFile::new("2-Data.db", second_path.clone())],
                    on_complete: Some(tx),
                })
                .await
                .unwrap();

            std::fs::write(&second_path, b"updated").unwrap();
            release_first_put.notify_one();
            rx.await.unwrap().unwrap();
            manager.shutdown().await;

            let hex = hex_prefix_for("2");
            let path = sstable_object_key("pfx", &hex, "ks.t", "2", "Data.db");
            let result = inner.get(&path).await.unwrap();
            let bytes = result.bytes().await.unwrap();
            assert_eq!(
                bytes.as_ref(),
                b"updated",
                "queued SSTable tasks must not retain pre-read component bytes"
            );
        });
    }

    #[test]
    fn missing_sstable_component_reports_compacted_away_skip() {
        // A source SSTable file disappearing between scan and read is the
        // compaction-vs-S3-sync race the upload manager treats as benign:
        // the compacted output of the merge will be uploaded under its own
        // generation, and the manifest should NOT pick up a partial copy of
        // the obsolete generation. The completion channel surfaces the
        // "skipped: source compacted away" sentinel so the caller can route
        // the outcome to INFO instead of ERROR.
        let rt = make_runtime();
        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let missing_path = dir.path().join("3-Data.db");
            std::fs::write(&missing_path, b"will be removed").unwrap();
            let file = SstableComponentFile::new("3-Data.db", &missing_path);
            std::fs::remove_file(&missing_path).unwrap();

            let store = Arc::new(InMemory::new());
            let manager = UploadManager::new(
                Arc::clone(&store) as Arc<dyn ObjectStore>,
                "pfx".into(),
                16,
                &tokio::runtime::Handle::current(),
            );
            let (tx, rx) = tokio::sync::oneshot::channel::<Result<(), String>>();

            manager
                .submit(UploadTask::SSTable {
                    table_id: "ks.t".into(),
                    sstable_id: "3".into(),
                    files: vec![file],
                    on_complete: Some(tx),
                })
                .await
                .unwrap();

            let err = rx.await.unwrap().unwrap_err();
            assert!(
                err.starts_with("skipped: source compacted away"),
                "missing component should surface the compacted-away skip sentinel, got: {err}"
            );
            manager.shutdown().await;

            let hex = hex_prefix_for("3");
            let path = sstable_object_key("pfx", &hex, "ks.t", "3", "Data.db");
            assert!(
                store.get(&path).await.is_err(),
                "missing component must not create an object"
            );
        });
    }

    #[test]
    fn delete_sstable_removes_ferrosa_components() {
        let rt = make_runtime();
        rt.block_on(async {
            let store = Arc::new(InMemory::new());
            let manager = UploadManager::new(
                Arc::clone(&store) as Arc<dyn ObjectStore>,
                "pfx".into(),
                16,
                &tokio::runtime::Handle::current(),
            );
            let table_id = "ks.t";
            let sstable_id = "7";
            let hex = hex_prefix_for(sstable_id);
            let components = [
                "Data.db",
                "Partitions.db",
                "Rows.db",
                "Filter.db",
                "Statistics.db",
                "TOC.txt",
                "CompressionInfo.db",
                "Digest.crc32",
                "CRC.db",
            ];

            for component in components {
                let path = sstable_object_key("pfx", &hex, table_id, sstable_id, component);
                store
                    .put(&path, Bytes::from_static(b"component").into())
                    .await
                    .unwrap();
            }

            let (tx, rx) = tokio::sync::oneshot::channel::<Result<(), String>>();
            manager
                .submit(UploadTask::DeleteSSTable {
                    table_id: table_id.into(),
                    sstable_id: sstable_id.into(),
                    grace_period: Duration::from_millis(0),
                    on_complete: Some(tx),
                })
                .await
                .unwrap();

            rx.await.unwrap().unwrap();
            manager.shutdown().await;

            for component in components {
                let path = sstable_object_key("pfx", &hex, table_id, sstable_id, component);
                assert!(
                    store.get(&path).await.is_err(),
                    "{component} should be deleted by DeleteSSTable"
                );
            }
        });
    }

    #[test]
    fn deferred_delete_grace_does_not_exhaust_delete_workers() {
        let rt = make_runtime();
        rt.block_on(async {
            let store = Arc::new(InMemory::new());
            let manager = UploadManager::new_with_pools(
                Arc::clone(&store) as Arc<dyn ObjectStore>,
                "pfx".into(),
                2,
                1,
                1,
                &tokio::runtime::Handle::current(),
            );
            let mut receivers = Vec::new();

            for i in 0..8 {
                let (tx, rx) = tokio::sync::oneshot::channel::<Result<(), String>>();
                manager
                    .submit(UploadTask::DeleteSSTable {
                        table_id: "ks.t".into(),
                        sstable_id: format!("stale-{i}"),
                        grace_period: Duration::from_secs(3600),
                        on_complete: Some(tx),
                    })
                    .await
                    .unwrap();
                receivers.push(rx);
            }

            tokio::time::sleep(Duration::from_millis(50)).await;
            for rx in &mut receivers {
                assert!(
                    matches!(
                        rx.try_recv(),
                        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
                    ),
                    "long-grace deletes should stay scheduled, not complete early with queue-full"
                );
            }

            manager.shutdown().await;
        });
    }

    #[test]
    fn upload_commit_log_segment() {
        let rt = make_runtime();
        rt.block_on(async {
            let store = Arc::new(InMemory::new());
            let manager = UploadManager::new(
                Arc::clone(&store) as Arc<dyn ObjectStore>,
                "node1".into(),
                16,
                &tokio::runtime::Handle::current(),
            );

            let segment_data = Bytes::from_static(b"commit-log-segment-bytes");
            manager
                .submit(UploadTask::CommitLogSegment {
                    segment_id: 42,
                    data: segment_data.clone(),
                    sha256: "abc123def456".into(), // pragma: allowlist secret
                })
                .await
                .unwrap();

            manager.shutdown().await;

            // Verify the segment is in the store at the correct hex-prefixed path.
            let hex = hex_prefix_for("42");
            let path = ObjectPath::from(format!("node1/commitlog-archive/{hex}/42.log"));
            let result = store.get(&path).await.unwrap();
            let bytes = result.bytes().await.unwrap();
            assert_eq!(bytes.as_ref(), b"commit-log-segment-bytes");
        });
    }

    struct ShortRead {
        remaining: usize,
        chunk: usize,
    }

    impl ShortRead {
        fn new(total: usize, chunk: usize) -> Self {
            Self {
                remaining: total,
                chunk,
            }
        }
    }

    impl tokio::io::AsyncRead for ShortRead {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let n = self.remaining.min(self.chunk).min(buf.remaining());
            if n > 0 {
                buf.put_slice(&vec![0x42; n]);
                self.remaining -= n;
            }
            Poll::Ready(Ok(()))
        }
    }

    struct PartSizeRecordingStore {
        inner: Arc<dyn ObjectStore>,
        part_sizes: Arc<std::sync::Mutex<Vec<usize>>>,
    }

    impl PartSizeRecordingStore {
        fn new(part_sizes: Arc<std::sync::Mutex<Vec<usize>>>) -> Self {
            Self {
                inner: Arc::new(InMemory::new()),
                part_sizes,
            }
        }
    }

    impl std::fmt::Display for PartSizeRecordingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "PartSizeRecordingStore")
        }
    }

    impl std::fmt::Debug for PartSizeRecordingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "PartSizeRecordingStore")
        }
    }

    struct PartSizeRecordingUpload {
        part_sizes: Arc<std::sync::Mutex<Vec<usize>>>,
    }

    impl std::fmt::Debug for PartSizeRecordingUpload {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "PartSizeRecordingUpload")
        }
    }

    #[async_trait::async_trait]
    impl object_store::MultipartUpload for PartSizeRecordingUpload {
        fn put_part(&mut self, data: object_store::PutPayload) -> object_store::UploadPart {
            let part_sizes = Arc::clone(&self.part_sizes);
            Box::pin(async move {
                part_sizes.lock().unwrap().push(data.content_length());
                Ok(())
            })
        }

        async fn complete(&mut self) -> object_store::Result<object_store::PutResult> {
            Ok(object_store::PutResult {
                e_tag: None,
                version: None,
            })
        }

        async fn abort(&mut self) -> object_store::Result<()> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for PartSizeRecordingStore {
        async fn put_opts(
            &self,
            _location: &object_store::path::Path,
            _payload: object_store::PutPayload,
            _opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            Err(object_store::Error::NotImplemented)
        }

        async fn put_multipart_opts(
            &self,
            _location: &object_store::path::Path,
            _opts: object_store::PutMultipartOpts,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            Ok(Box::new(PartSizeRecordingUpload {
                part_sizes: Arc::clone(&self.part_sizes),
            }))
        }

        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }

        async fn delete(&self, location: &object_store::path::Path) -> object_store::Result<()> {
            self.inner.delete(location).await
        }

        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'_, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
        ) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }

        async fn copy_if_not_exists(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
        ) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    struct RejectSinglePutStore {
        inner: Arc<dyn ObjectStore>,
        multipart_started: Arc<AtomicUsize>,
        single_put_started: Arc<AtomicUsize>,
        reject_single_put: bool,
    }

    impl RejectSinglePutStore {
        fn new(inner: Arc<dyn ObjectStore>) -> Self {
            Self {
                inner,
                multipart_started: Arc::new(AtomicUsize::new(0)),
                single_put_started: Arc::new(AtomicUsize::new(0)),
                reject_single_put: true,
            }
        }

        fn allow_single_put(inner: Arc<dyn ObjectStore>) -> Self {
            Self {
                inner,
                multipart_started: Arc::new(AtomicUsize::new(0)),
                single_put_started: Arc::new(AtomicUsize::new(0)),
                reject_single_put: false,
            }
        }
    }

    impl std::fmt::Display for RejectSinglePutStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "RejectSinglePutStore")
        }
    }

    impl std::fmt::Debug for RejectSinglePutStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "RejectSinglePutStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for RejectSinglePutStore {
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.single_put_started.fetch_add(1, Ordering::SeqCst);
            if self.reject_single_put {
                Err(object_store::Error::NotImplemented)
            } else {
                self.inner.put_opts(location, payload, opts).await
            }
        }

        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOpts,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.multipart_started.fetch_add(1, Ordering::SeqCst);
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }

        async fn delete(&self, location: &object_store::path::Path) -> object_store::Result<()> {
            self.inner.delete(location).await
        }

        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'_, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
        ) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }

        async fn copy_if_not_exists(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
        ) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    struct BlockingFirstPutStore {
        inner: Arc<dyn ObjectStore>,
        put_count: AtomicUsize,
        first_put_started: Arc<Notify>,
        release_first_put: Arc<Notify>,
    }

    impl BlockingFirstPutStore {
        fn new(inner: Arc<dyn ObjectStore>) -> Self {
            Self {
                inner,
                put_count: AtomicUsize::new(0),
                first_put_started: Arc::new(Notify::new()),
                release_first_put: Arc::new(Notify::new()),
            }
        }
    }

    impl std::fmt::Display for BlockingFirstPutStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "BlockingFirstPutStore")
        }
    }

    impl std::fmt::Debug for BlockingFirstPutStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "BlockingFirstPutStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for BlockingFirstPutStore {
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            if self.put_count.fetch_add(1, Ordering::SeqCst) == 0 {
                self.first_put_started.notify_one();
                self.release_first_put.notified().await;
            }
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOpts,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }

        async fn delete(&self, location: &object_store::path::Path) -> object_store::Result<()> {
            self.inner.delete(location).await
        }

        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'_, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
        ) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }

        async fn copy_if_not_exists(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
        ) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    /// t_31e0929c: one panicking upload must fail that upload, not close the
    /// write-behind pipeline. One worker, so the panic and the next task hit
    /// the same worker.
    #[test]
    fn a_panicking_upload_fails_only_itself_and_the_pipeline_keeps_uploading() {
        let rt = make_runtime();
        rt.block_on(async {
            let inner = Arc::new(InMemory::new());
            let store = Arc::new(PanicFirstPutStore {
                inner: Arc::clone(&inner) as Arc<dyn ObjectStore>,
                puts: AtomicUsize::new(0),
            });
            let manager = UploadManager::new_with_pools(
                store as Arc<dyn ObjectStore>,
                "p".into(),
                16,
                1,
                1,
                &tokio::runtime::Handle::current(),
            );
            let upload = |id: &str| {
                let (tx, rx) = tokio::sync::oneshot::channel::<Result<(), String>>();
                (
                    UploadTask::SSTableBytes {
                        table_id: "ks.t".into(),
                        sstable_id: id.into(),
                        files: vec![SstableComponentBytes::new(
                            "Data.db",
                            Bytes::from_static(b"bytes"),
                        )],
                        on_complete: Some(tx),
                    },
                    rx,
                )
            };
            let panics_before = crate::metrics::upload_task_panics_total();

            let (first, first_rx) = upload("1");
            manager.submit(first).await.unwrap();
            let first_result = first_rx
                .await
                .expect("a panicked upload still answers its caller");
            assert!(
                first_result.as_ref().is_err_and(|e| e.contains("panicked")),
                "{first_result:?}"
            );
            assert!(crate::metrics::upload_task_panics_total() > panics_before);

            let (second, second_rx) = upload("2");
            manager
                .submit(second)
                .await
                .expect("the pipeline is still open after a panic");
            second_rx
                .await
                .expect("the worker survived the panic and ran the next upload")
                .expect("the next upload succeeds");
            let hex = hex_prefix_for("2");
            let path = sstable_object_key("p", &hex, "ks.t", "2", "Data.db");
            inner.get(&path).await.expect("uploaded after the panic");
            manager.shutdown().await;
        });
    }

    struct PanicFirstPutStore {
        inner: Arc<dyn ObjectStore>,
        puts: AtomicUsize,
    }

    impl std::fmt::Display for PanicFirstPutStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "PanicFirstPutStore")
        }
    }

    impl std::fmt::Debug for PanicFirstPutStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "PanicFirstPutStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for PanicFirstPutStore {
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            if self.puts.fetch_add(1, Ordering::SeqCst) == 0 {
                panic!("object store client panicked mid-put");
            }
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOpts,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }

        async fn delete(&self, location: &object_store::path::Path) -> object_store::Result<()> {
            self.inner.delete(location).await
        }

        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'_, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
        ) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }

        async fn copy_if_not_exists(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
        ) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }
}

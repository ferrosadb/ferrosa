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

//! Sled-backed Raft log storage.
//!
//! [`SledLogStore`] persists Raft log entries and vote metadata using
//! [sled](https://docs.rs/sled) — an embedded, ordered key-value store.
//!
//! Two named trees are used:
//!
//! - **`log`** — log entries keyed by big-endian `u64` index so that sled's
//!   ordered iteration yields entries in index order.
//! - **`meta`** — small metadata values: `vote`, `committed`, and
//!   `last_purged`.
//!
//! Correctness: reversed apply ranges fail before an empty materialization can
//! reach OpenRaft; valid ranges preserve ordered, bounded-by-request reads.
//! Last revised: 2026-08-27
//! Last changed: Rejected reversed Raft log ranges at the storage boundary.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::fs;
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use openraft::storage::{LogFlushed, VoteFlushed};
use openraft::{
    AnyError, Entry, LogId, LogState, RaftLogReader, StorageError, StorageIOError, Vote,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    FerrosRaftConfig, IndexNodeStatus, NodeInfo, NodeState, RaftCommand, RaftOp, RaftResponse,
    Token,
};
use crate::config::ClusterConfig;
use ferrosa_common::CqlType;
use ferrosa_schema::metadata::aggregate::UserAggregateMetadata;
use ferrosa_schema::metadata::function::UserFunctionMetadata;
use ferrosa_schema::metadata::index::IndexMetadata;
use ferrosa_schema::metadata::keyspace::{KeyspaceMetadata, KeyspaceUpdates};
use ferrosa_schema::metadata::table::{TableMetadata, TableUpdates};
use ferrosa_schema::metadata::user_type::UserTypeMetadata;
use ferrosa_schema::{GrantEntry, Permission, Resource, RoleMetadata, RoleUpdates};

openraft::declare_raft_types!(
    /// Legacy Raft type configuration for entries written before UpdateNodeInfo
    /// was inserted into the middle of `RaftOp`.
    #[allow(dead_code)]
    LegacyFerrosRaftConfigPreUpdateNodeInfo:
        D            = LegacyRaftCommandPreUpdateNodeInfo,
        R            = RaftResponse,
        NodeId       = u64,
        Node         = openraft::BasicNode,
        Entry        = openraft::Entry<LegacyFerrosRaftConfigPreUpdateNodeInfo>,
        SnapshotData = std::io::Cursor<Vec<u8>>,
        AsyncRuntime = openraft::TokioRuntime,
);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct LegacyRaftCommandPreUpdateNodeInfo {
    op: LegacyRaftOpPreUpdateNodeInfo,
    schema_version: Uuid,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum LegacyRaftOpPreUpdateNodeInfo {
    CreateKeyspace(KeyspaceMetadata),
    DropKeyspace(String),
    CreateTable(Box<TableMetadata>),
    DropTable {
        keyspace: String,
        table: String,
    },
    AlterKeyspace {
        name: String,
        updates: KeyspaceUpdates,
    },
    AlterTable {
        keyspace: String,
        table: String,
        updates: Box<TableUpdates>,
    },
    CreateRole(RoleMetadata),
    AlterRole {
        name: String,
        updates: RoleUpdates,
    },
    DropRole(String),
    Grant(GrantEntry),
    Revoke {
        role: String,
        resource: Resource,
        permission: Permission,
    },
    CreateIndex(IndexMetadata),
    DropIndex {
        keyspace: String,
        table: String,
        index: String,
    },
    IndexStatus {
        node_id: u64,
        keyspace: String,
        table: String,
        index_name: String,
        status: IndexNodeStatus,
    },
    CreateType(UserTypeMetadata),
    DropType {
        keyspace: String,
        name: String,
    },
    CreateFunction(UserFunctionMetadata),
    DropFunction {
        keyspace: String,
        name: String,
        arg_types: Vec<CqlType>,
    },
    CreateAggregate(UserAggregateMetadata),
    DropAggregate {
        keyspace: String,
        name: String,
        arg_types: Vec<CqlType>,
    },
    JoinNode(NodeInfo),
    LeaveNode {
        node_id: u64,
    },
    AssignTokens {
        node_id: u64,
        tokens: Vec<Token>,
    },
    UpdateConfig(ClusterConfig),
    ApproveNode {
        host_id: Uuid,
    },
    SetNodeState {
        node_id: u64,
        state: NodeState,
    },
}

impl From<LegacyRaftOpPreUpdateNodeInfo> for RaftOp {
    fn from(value: LegacyRaftOpPreUpdateNodeInfo) -> Self {
        match value {
            LegacyRaftOpPreUpdateNodeInfo::CreateKeyspace(ks) => Self::CreateKeyspace(ks),
            LegacyRaftOpPreUpdateNodeInfo::DropKeyspace(name) => Self::DropKeyspace(name),
            LegacyRaftOpPreUpdateNodeInfo::CreateTable(table) => Self::CreateTable(table),
            LegacyRaftOpPreUpdateNodeInfo::DropTable { keyspace, table } => {
                Self::DropTable { keyspace, table }
            }
            LegacyRaftOpPreUpdateNodeInfo::AlterKeyspace { name, updates } => {
                Self::AlterKeyspace { name, updates }
            }
            LegacyRaftOpPreUpdateNodeInfo::AlterTable {
                keyspace,
                table,
                updates,
            } => Self::AlterTable {
                keyspace,
                table,
                updates,
            },
            LegacyRaftOpPreUpdateNodeInfo::CreateRole(role) => Self::CreateRole(role),
            LegacyRaftOpPreUpdateNodeInfo::AlterRole { name, updates } => {
                Self::AlterRole { name, updates }
            }
            LegacyRaftOpPreUpdateNodeInfo::DropRole(name) => Self::DropRole(name),
            LegacyRaftOpPreUpdateNodeInfo::Grant(entry) => Self::Grant(entry),
            LegacyRaftOpPreUpdateNodeInfo::Revoke {
                role,
                resource,
                permission,
            } => Self::Revoke {
                role,
                resource,
                permission,
            },
            LegacyRaftOpPreUpdateNodeInfo::CreateIndex(index) => Self::CreateIndex(index),
            LegacyRaftOpPreUpdateNodeInfo::DropIndex {
                keyspace,
                table,
                index,
            } => Self::DropIndex {
                keyspace,
                table,
                index,
            },
            LegacyRaftOpPreUpdateNodeInfo::IndexStatus {
                node_id,
                keyspace,
                table,
                index_name,
                status,
            } => Self::IndexStatus {
                node_id,
                keyspace,
                table,
                index_name,
                status,
            },
            LegacyRaftOpPreUpdateNodeInfo::CreateType(udt) => Self::CreateType(udt),
            LegacyRaftOpPreUpdateNodeInfo::DropType { keyspace, name } => {
                Self::DropType { keyspace, name }
            }
            LegacyRaftOpPreUpdateNodeInfo::CreateFunction(func) => Self::CreateFunction(func),
            LegacyRaftOpPreUpdateNodeInfo::DropFunction {
                keyspace,
                name,
                arg_types,
            } => Self::DropFunction {
                keyspace,
                name,
                arg_types,
            },
            LegacyRaftOpPreUpdateNodeInfo::CreateAggregate(agg) => Self::CreateAggregate(agg),
            LegacyRaftOpPreUpdateNodeInfo::DropAggregate {
                keyspace,
                name,
                arg_types,
            } => Self::DropAggregate {
                keyspace,
                name,
                arg_types,
            },
            LegacyRaftOpPreUpdateNodeInfo::JoinNode(node) => Self::JoinNode(node),
            LegacyRaftOpPreUpdateNodeInfo::LeaveNode { node_id } => Self::LeaveNode { node_id },
            LegacyRaftOpPreUpdateNodeInfo::AssignTokens { node_id, tokens } => {
                Self::AssignTokens { node_id, tokens }
            }
            LegacyRaftOpPreUpdateNodeInfo::UpdateConfig(config) => Self::UpdateConfig(config),
            LegacyRaftOpPreUpdateNodeInfo::ApproveNode { host_id } => Self::ApproveNode { host_id },
            LegacyRaftOpPreUpdateNodeInfo::SetNodeState { node_id, state } => {
                Self::SetNodeState { node_id, state }
            }
        }
    }
}

fn convert_legacy_entry_pre_update_node_info(
    entry: openraft::Entry<LegacyFerrosRaftConfigPreUpdateNodeInfo>,
) -> Entry<FerrosRaftConfig> {
    let payload = match entry.payload {
        openraft::EntryPayload::Blank => openraft::EntryPayload::Blank,
        openraft::EntryPayload::Membership(membership) => {
            openraft::EntryPayload::Membership(membership)
        }
        openraft::EntryPayload::Normal(cmd) => openraft::EntryPayload::Normal(RaftCommand {
            op: cmd.op.into(),
            schema_version: cmd.schema_version,
        }),
    };
    Entry {
        log_id: entry.log_id,
        payload,
    }
}

// ---------------------------------------------------------------------------
// Meta-tree keys
// ---------------------------------------------------------------------------

const META_VOTE: &[u8] = b"vote";
const META_COMMITTED: &[u8] = b"committed";
const META_LAST_PURGED: &[u8] = b"last_purged";

#[derive(Debug, Default, Clone)]
pub struct RecoveredTopology {
    pub members: BTreeMap<u64, NodeInfo>,
    pub token_map: BTreeMap<Token, u64>,
}

// ---------------------------------------------------------------------------
// SledLogStore
// ---------------------------------------------------------------------------

/// Sled-backed implementation of openraft's `RaftLogStorage` and
/// `RaftLogReader` traits.
pub struct SledLogStore {
    #[allow(dead_code)]
    db: sled::Db,
    /// Tree for log entries: key = big-endian u64 index, value = bincode(Entry).
    log: sled::Tree,
    /// Tree for metadata: vote, committed, last_purged.
    meta: sled::Tree,
    /// Highest log index the state machine has *durably* persisted, or 0 when
    /// nothing is known to be durable yet.
    ///
    /// Shared with the state machine, which raises it only after a snapshot
    /// has been fsynced. `purge` will not delete past it: entries above this
    /// index exist nowhere else on this node, so deleting them is
    /// unrecoverable. See `crate::raft::local_state::purge_ceiling`.
    durable_applied: std::sync::Arc<std::sync::atomic::AtomicU64>,
    recovery_admission: std::sync::Arc<super::quarantine::RecoveryAdmission>,
    /// Writes the log and makes it durable off the Raft core loop; see
    /// [`GroupFlusher`].
    flusher: GroupFlusher,
    /// Appended entries not yet written into sled; shared with every reader.
    staged: StagedEntries,
    /// The committed marker this process last saved, `None` until it saves
    /// one. `save_committed` queues the sled write, so `read_committed`
    /// answers from here first.
    saved_committed: std::sync::Arc<std::sync::Mutex<Option<Option<LogId<u64>>>>>,
    fsync_delay: FsyncDelay,
}

/// Test-only fsync delay. Every raft log store whose path lies under a
/// registered root sleeps for the registered time after each real flush, so a
/// test can make one cluster's disk slow without touching other tests in the
/// same process. Compiled to nothing outside tests.
#[derive(Clone, Default)]
pub(crate) struct FsyncDelay {
    #[cfg(test)]
    path: std::path::PathBuf,
}

#[cfg(test)]
static FSYNC_DELAYS: std::sync::Mutex<Vec<(std::path::PathBuf, std::time::Duration)>> =
    std::sync::Mutex::new(Vec::new());

impl FsyncDelay {
    #[cfg_attr(not(test), allow(unused_variables))]
    fn for_path(path: &Path) -> Self {
        Self {
            #[cfg(test)]
            path: path.to_path_buf(),
        }
    }

    /// Delay every fsync of a log store under `root` by `delay`.
    #[cfg(test)]
    pub(crate) fn set(root: &Path, delay: std::time::Duration) {
        let mut delays = FSYNC_DELAYS.lock().expect("fsync delay registry poisoned");
        delays.retain(|(r, _)| r != root);
        delays.push((root.to_path_buf(), delay));
    }

    /// Sleep for this store's registered delay, if any.
    fn apply(&self) {
        #[cfg(test)]
        {
            let delay = FSYNC_DELAYS
                .lock()
                .expect("fsync delay registry poisoned")
                .iter()
                .find(|(root, _)| self.path.starts_with(root))
                .map(|(_, d)| *d);
            if let Some(delay) = delay {
                std::thread::sleep(delay);
            }
        }
    }
}

/// Test-only: a sled flush in progress, held for as long as this value lives.
///
/// sled 0.34 guards every tree in the process with ONE concurrency-control
/// lock (`sled::concurrency_control`). `Db::flush` holds its read side for the
/// whole fsync, and `Tree::apply_batch` needs its write side, so on a slow disk
/// every batch in the process waits for the fsync, and once a writer is waiting
/// every later read waits too. [`FsyncDelay`] sleeps after the flush returns,
/// outside that lock, so it cannot model this. This holds the same read side
/// (sled runs a merge operator under it) on a scratch database until dropped,
/// which is what a real fsync on a slow or contended disk does.
///
/// The lock is process-wide, so a stall reaches every test in the same
/// process. Under `cargo test` (one process, many threads) a test that holds
/// one must carry `#[serial_test::serial(sled_global_lock)]`, as must every
/// test with a wall-clock bound on Raft progress, or the stall lands inside
/// that bound. nextest runs one process per test, so it never overlaps them.
#[cfg(test)]
pub(crate) struct SledFlushStall {
    release: Option<std::sync::mpsc::Sender<()>>,
    holder: Option<std::thread::JoinHandle<()>>,
    _dir: tempfile::TempDir,
}

#[cfg(test)]
impl SledFlushStall {
    /// Returns once the lock is held.
    pub(crate) fn begin() -> Self {
        let dir = tempfile::tempdir().expect("scratch dir for the stalled flush");
        let db = sled::open(dir.path()).expect("scratch sled db");
        let tree = db.open_tree("stall").expect("scratch tree");
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let entered_tx = std::sync::Mutex::new(entered_tx);
        let release_rx = std::sync::Mutex::new(release_rx);
        tree.set_merge_operator(move |_key: &[u8], _old: Option<&[u8]>, _new: &[u8]| {
            let entered = entered_tx.lock().expect("stall entry signal").send(());
            assert!(entered.is_ok(), "the stall's owner is gone before it began");
            // Err means the owner dropped without sending: release as well.
            let _released = release_rx.lock().expect("stall release signal").recv();
            None
        });
        let holder = std::thread::Builder::new()
            .name("sled-flush-stall".into())
            .spawn(move || {
                tree.merge(b"stall", b"held").expect("stalled merge");
                drop(tree);
                drop(db);
            })
            .expect("spawn the stall holder");
        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the stall did not take sled's lock within 10 s");
        Self {
            release: Some(release_tx),
            holder: Some(holder),
            _dir: dir,
        }
    }
}

#[cfg(test)]
impl Drop for SledFlushStall {
    fn drop(&mut self) {
        drop(self.release.take());
        if let Some(holder) = self.holder.take() {
            if holder.join().is_err() && !std::thread::panicking() {
                panic!("the sled flush stall holder panicked");
            }
        }
    }
}

/// One append waiting for the fsync that makes it durable. It carries its own
/// `Db` handle so the flusher thread holds the database (and sled's directory
/// lock) only while a group is in flight, never while idle.
struct FlushRequest {
    db: sled::Db,
    /// The sled write this request makes, run on the log-IO thread, in
    /// submission order, before its group's flush. `None` for a request that
    /// only waits for durability.
    stage: Option<Work>,
    /// Does `durable` wait for a flush? `false` for writes nobody waits to be
    /// durable (the committed hint, truncate, purge): they reach disk with
    /// the next flush, and must not cost one of their own.
    needs_flush: bool,
    durable: Box<dyn FnOnce(std::io::Result<()>) + Send>,
}

/// A sled write run on the log-IO thread. `Err` carries what failed.
type Stage = Box<dyn FnOnce() -> Result<(), String> + Send>;

/// The sled write a [`FlushRequest`] makes.
enum Work {
    /// Log entries to insert. Kept as data, not a closure, so the log-IO
    /// thread can write the appends of one group as one sled batch.
    Append(AppendWork),
    /// Any other write (vote, committed hint, truncate, purge).
    Other(Stage),
}

/// One log entry's sled key and serialized value.
type LogRow = ([u8; 8], Vec<u8>);

/// Entries for the log tree, serialized, and the tail to mark once sled
/// holds them.
struct AppendWork {
    log: sled::Tree,
    rows: Vec<LogRow>,
    written: Vec<LogId<u64>>,
    staged: StagedEntries,
}

/// The log's newest entries, in memory, so the Raft core reads them without
/// touching sled.
///
/// Holds every entry `append` has accepted that the log-IO thread has not yet
/// written into sled (readable the moment `append` returns, as openraft
/// requires), plus up to [`LogTail::RETAINED`] of the newest entries sled
/// already holds. The core reads entries to apply them right after they
/// commit, and replication reads the newest ones; served from here, neither
/// waits behind sled's lock, which any flush in the process can hold (forge
/// t_389eb8b4). Entries not yet in sled are never evicted; they are bounded
/// by [`GroupFlusher::QUEUE`] pending appends, past which `append` waits.
#[derive(Default)]
struct LogTail {
    /// By index: the entry, and whether sled holds it yet.
    entries: BTreeMap<u64, (Entry<FerrosRaftConfig>, bool)>,
}

impl LogTail {
    /// Entries sled already holds that are still kept in memory.
    const RETAINED: usize = 1024;

    /// Accept appended entries, not yet in sled. They replace whatever the
    /// tail held at their indexes.
    fn accept(&mut self, entries: Vec<Entry<FerrosRaftConfig>>) {
        for entry in entries {
            self.entries.insert(entry.log_id.index, (entry, false));
        }
    }

    /// sled now holds `written`; evict the oldest entries sled holds while
    /// more than [`Self::RETAINED`] entries are kept. An index whose entry
    /// was replaced since (after a truncate) keeps its newer, unwritten entry.
    fn written(&mut self, written: &[LogId<u64>]) {
        for log_id in written {
            if let Some((entry, in_sled)) = self.entries.get_mut(&log_id.index) {
                if entry.log_id == *log_id {
                    *in_sled = true;
                }
            }
        }
        while self.entries.len() > Self::RETAINED {
            match self.entries.first_key_value() {
                Some((_, (_, true))) => {
                    self.entries.pop_first();
                }
                // The oldest is not in sled yet: nothing older can go either.
                _ => break,
            }
        }
    }

    /// The kept entries in `bounds`, ascending.
    fn range(
        &self,
        bounds: (std::ops::Bound<u64>, std::ops::Bound<u64>),
    ) -> Vec<Entry<FerrosRaftConfig>> {
        // `BTreeMap::range` panics on (Excluded(i), Excluded(i)); it is empty.
        if matches!(bounds, (std::ops::Bound::Excluded(a), std::ops::Bound::Excluded(b)) if a == b)
        {
            return Vec::new();
        }
        self.entries
            .range(bounds)
            .map(|(_, (entry, _))| entry.clone())
            .collect()
    }

    fn log_id_at(&self, index: u64) -> Option<LogId<u64>> {
        self.entries.get(&index).map(|(entry, _)| entry.log_id)
    }

    /// The newest entry. Kept entries are the newest the log has: appends
    /// are contiguous, and truncate and purge drop what they cover.
    fn last(&self) -> Option<LogId<u64>> {
        self.entries
            .last_key_value()
            .map(|(_, (entry, _))| entry.log_id)
    }

    /// Drop every entry at or past `index`.
    fn truncate_from(&mut self, index: u64) {
        drop(self.entries.split_off(&index));
    }

    /// Drop every entry at or before `index`.
    fn purge_through(&mut self, index: u64) {
        self.entries = self.entries.split_off(&index.saturating_add(1));
    }
}

/// The [`LogTail`], shared by the store, its readers and the log-IO thread.
type StagedEntries = std::sync::Arc<std::sync::Mutex<LogTail>>;

/// Lock the log tail. Each operation leaves the map consistent before it can
/// panic, so a poisoned lock is taken as is.
fn staged_lock(staged: &StagedEntries) -> std::sync::MutexGuard<'_, LogTail> {
    staged
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Group commit for the Raft log, and the only thread that writes it.
///
/// sled's `apply_batch` only stages entries in its in-process write buffer;
/// they reach the disk at the next flush (sled's own timer flushes every
/// 500 ms). Reporting `LogFlushed` before that let an entry Raft already
/// counted as persisted vanish in a crash (forge t_deafd7c4; regression test
/// `an_entry_reported_durable_survives_a_kill_right_after_the_report`).
///
/// One dedicated thread takes every queued request, runs their sled writes
/// in order (consecutive appends as one sled batch, so the group takes
/// sled's write lock once for them, not once each), flushes once for all of
/// them, then reports to each in order. One fsync covers every request that queued while the previous one
/// ran: under load the group grows instead of the queue.
///
/// The writes run here, not on the Raft core, because sled guards every tree
/// in the process with one lock (`sled::concurrency_control`): a flush holds
/// its read side for the whole fsync, and `apply_batch` needs its write side.
/// A core that awaited its own `apply_batch` waited for the fsync, and answered
/// no heartbeat, vote or leadership check meanwhile (forge t_389eb8b4). Here a
/// batch and a flush never overlap, and the core only queues work.
///
/// A sled write that fails leaves the log unable to stay contiguous, so it
/// poisons the store: that request and every later one are reported failed,
/// and openraft stops on the error.
#[derive(Clone)]
struct GroupFlusher {
    tx: tokio::sync::mpsc::Sender<FlushRequest>,
    /// Read only by tests that count the thread's sled writes.
    #[cfg_attr(not(test), allow(dead_code))]
    stats: std::sync::Arc<FlushStats>,
}

/// What the log-IO thread did, for tests that count its sled writes.
#[derive(Default)]
struct FlushStats {
    /// Groups that carried at least one log append.
    append_groups: std::sync::atomic::AtomicU64,
    /// Log appends taken off the queue.
    appends: std::sync::atomic::AtomicU64,
    /// `apply_batch` calls on the log tree for those appends.
    log_batches: std::sync::atomic::AtomicU64,
}

impl GroupFlusher {
    /// Requests waiting at once. A full queue makes the submitter wait, on
    /// the async runtime, without blocking a thread.
    const QUEUE: usize = 4096;

    fn spawn(delay: FsyncDelay) -> std::io::Result<Self> {
        let (tx, mut rx) = tokio::sync::mpsc::channel(Self::QUEUE);
        let stats = std::sync::Arc::new(FlushStats::default());
        let thread_stats = std::sync::Arc::clone(&stats);
        std::thread::Builder::new()
            .name("raft-log-flush".into())
            .spawn(move || Self::run(&mut rx, &delay, &thread_stats))?;
        Ok(Self { tx, stats })
    }

    /// Exits when every store handle (and so every sender) is gone.
    fn run(
        rx: &mut tokio::sync::mpsc::Receiver<FlushRequest>,
        delay: &FsyncDelay,
        stats: &FlushStats,
    ) {
        let mut failing = false;
        let mut poisoned: Option<String> = None;
        while let Some(first) = rx.blocking_recv() {
            // Take what is queued now, at most one queue's worth so a steady
            // stream of submitters cannot hold the flush off forever. A closed
            // channel ends the drain here and the outer `recv` next.
            let mut group = vec![first];
            while group.len() <= Self::QUEUE {
                match rx.try_recv() {
                    Ok(request) => group.push(request),
                    Err(_empty_or_closed) => break,
                }
            }
            let staged = Self::stage_group(&mut group, &mut poisoned, stats);
            if !group.iter().any(|request| request.needs_flush) {
                for (request, stage_error) in group.into_iter().zip(staged) {
                    (request.durable)(
                        stage_error.map_or(Ok(()), |e| Err(std::io::Error::other(e))),
                    );
                }
                continue;
            }
            let flushed = group[0].db.flush();
            delay.apply();
            // Report edges, not every failed group.
            match (&flushed, failing) {
                (Err(error), false) => {
                    failing = true;
                    tracing::error!(%error, appends = group.len(),
                        "raft log flush failed; these appends are reported NOT durable");
                }
                (Ok(_), true) => {
                    failing = false;
                    tracing::info!("raft log flush recovered");
                }
                _ => {}
            }
            let flush_error = flushed.err().map(|e| format!("raft log flush failed: {e}"));
            for (request, stage_error) in group.into_iter().zip(staged) {
                (request.durable)(match stage_error.or_else(|| flush_error.clone()) {
                    None => Ok(()),
                    Some(e) => Err(std::io::Error::other(e)),
                });
            }
        }
    }

    /// Run the group's sled writes in queue order, consecutive appends as
    /// one batch ([`Self::write_appends`]). Returns, per request, why it
    /// cannot be reported durable (`None` when it can, pending the flush). The
    /// first failure poisons the store for good; it is logged once.
    fn stage_group(
        group: &mut [FlushRequest],
        poisoned: &mut Option<String>,
        stats: &FlushStats,
    ) -> Vec<Option<String>> {
        let mut outcome = Vec::with_capacity(group.len());
        // Appends waiting to be written, with their slots in `outcome`.
        let mut appends: Vec<(usize, AppendWork)> = Vec::new();
        let mut group_appends = 0u64;
        for request in group.iter_mut() {
            if let Some(cause) = poisoned.as_ref() {
                // Dropped unrun: a caller awaiting this write sees it fail.
                drop(request.stage.take());
                outcome.push(Some(format!(
                    "raft log store is poisoned by an earlier failed write: {cause}"
                )));
                continue;
            }
            let work = request.stage.take();
            outcome.push(None);
            let slot = outcome.len() - 1;
            match work {
                None => {}
                Some(Work::Append(append)) => {
                    group_appends += 1;
                    appends.push((slot, append));
                }
                Some(Work::Other(stage)) => {
                    // Appends queued before this write land before it.
                    Self::write_appends(&mut appends, &mut outcome, poisoned, stats);
                    if poisoned.is_none() {
                        if let Err(cause) = stage() {
                            Self::poison(cause, &[slot], &mut outcome, poisoned);
                        }
                    }
                }
            }
        }
        Self::write_appends(&mut appends, &mut outcome, poisoned, stats);
        if group_appends > 0 {
            stats
                .append_groups
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            stats
                .appends
                .fetch_add(group_appends, std::sync::atomic::Ordering::Relaxed);
        }
        outcome
    }

    /// Write `appends` (consecutive in the queue) to the log as ONE sled
    /// batch, so a group pays sled's process-wide write lock once, not once
    /// per append: each acquisition waits out any flush in the process
    /// (t_ee490f6c). Their entries are then marked written in the tail.
    fn write_appends(
        appends: &mut Vec<(usize, AppendWork)>,
        outcome: &mut [Option<String>],
        poisoned: &mut Option<String>,
        stats: &FlushStats,
    ) {
        let Some((_, first)) = appends.first() else {
            return;
        };
        let (log, staged) = (first.log.clone(), first.staged.clone());
        let slots: Vec<usize> = appends.iter().map(|(slot, _)| *slot).collect();
        if let Some(cause) = poisoned.as_ref() {
            let cause = format!("raft log store is poisoned by an earlier failed write: {cause}");
            for slot in slots {
                outcome[slot] = Some(cause.clone());
            }
            appends.clear();
            return;
        }
        let mut batch = sled::Batch::default();
        let mut written = Vec::new();
        for (_, append) in appends.drain(..) {
            for (key, value) in append.rows {
                batch.insert(&key, value);
            }
            written.extend(append.written);
        }
        stats
            .log_batches
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        match log.apply_batch(batch) {
            Ok(()) => staged_lock(&staged).written(&written),
            Err(e) => Self::poison(format!("log append failed: {e}"), &slots, outcome, poisoned),
        }
    }

    /// Record `cause` against `slots` and poison the store.
    fn poison(
        cause: String,
        slots: &[usize],
        outcome: &mut [Option<String>],
        poisoned: &mut Option<String>,
    ) {
        tracing::error!(%cause,
            "raft log write failed; the store is poisoned and every later \
             append, vote and truncate on it fails");
        for slot in slots {
            outcome[*slot] = Some(cause.clone());
        }
        *poisoned = Some(cause);
    }

    /// Queue `request` behind the requests already waiting. Waits only while
    /// the queue is full; that is logged, since it means the disk is
    /// [`Self::QUEUE`] requests behind.
    async fn submit(&self, request: FlushRequest) {
        let request = match self.tx.try_send(request) {
            Ok(()) => return,
            Err(tokio::sync::mpsc::error::TrySendError::Closed(request)) => request,
            Err(tokio::sync::mpsc::error::TrySendError::Full(request)) => {
                tracing::warn!(
                    queue = Self::QUEUE,
                    "raft log-IO queue is full; the Raft core waits for the disk"
                );
                match self.tx.send(request).await {
                    Ok(()) => return,
                    Err(tokio::sync::mpsc::error::SendError(request)) => request,
                }
            }
        };
        (request.durable)(Err(std::io::Error::other(
            "raft log flusher thread is gone; the write is not durable",
        )));
    }

    /// Run `stage` on the log-IO thread and return its outcome once it has
    /// run, without waiting for the flush that makes it durable (the next
    /// flush does). For the rare writes whose effect the caller must see on
    /// return: truncate and purge.
    // openraft's StorageError is third-party; this is the metadata Raft log, not the data path.
    #[allow(clippy::result_large_err)]
    async fn run_staged<T: Send + 'static>(
        &self,
        db: sled::Db,
        stage: impl FnOnce() -> Result<T, Box<StorageIOError<u64>>> + Send + 'static,
    ) -> Result<T, StorageError<u64>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let stage: Stage = Box::new(move || {
            let result = stage();
            let failure = result.as_ref().err().map(|e| e.to_string());
            // The caller may have stopped waiting; the write stands either way.
            let _caller_gone = tx.send(result);
            failure.map_or(Ok(()), Err)
        });
        let request = FlushRequest {
            db,
            stage: Some(Work::Other(stage)),
            needs_flush: false,
            durable: Box::new(|_durable| {}),
        };
        self.submit(request).await;
        match rx.await {
            Ok(result) => result.map_err(|e| (*e).into()),
            Err(_) => Err(
                StorageIOError::write_logs(to_any_error(std::io::Error::other(
                    "the raft log-IO thread dropped this write unrun (store poisoned or gone)",
                )))
                .into(),
            ),
        }
    }
}

/// A read-only view retained for verifying retirement after Core has stopped.
/// It introduces no new persistence or acknowledgement boundary.
/// One committed entry streamed by [`CommittedLogReader::committed_entries_from`].
pub(crate) type CommittedEntry = Result<Entry<FerrosRaftConfig>, Box<StorageIOError<u64>>>;

/// The committed marker read once, and the entries up to it.
pub(crate) type CommittedEntries<I> = (Option<LogId<u64>>, I);

#[derive(Clone)]
pub(crate) struct CommittedLogReader {
    meta: sled::Tree,
    log: sled::Tree,
}

impl CommittedLogReader {
    /// Stream the durable log from `first` to its end, decoding ONE entry per
    /// step straight off sled's range cursor, together with the committed
    /// marker (a hint, for the caller's messages).
    ///
    /// Recovery is WAL replay, so the bound is the durable log, NOT the
    /// marker: `save_committed` writes the marker without an fsync of its
    /// own, so after a crash it can lag the log or be missing (forge
    /// t_deafd7c4). Entries past the true commit point may be yielded; the
    /// caller must only act on an entry whose effect it can prove was
    /// applied (and therefore committed), as incarnation recovery does.
    /// Nothing is collected: memory is one entry regardless of how far the
    /// log runs past a snapshot. Contiguity is NOT checked here; the caller
    /// owns that. Every decode error is yielded, never skipped.
    pub(crate) fn committed_entries_from(
        &self,
        first: u64,
    ) -> Result<CommittedEntries<impl Iterator<Item = CommittedEntry>>, Box<StorageIOError<u64>>>
    {
        let committed = self.read()?;
        let entries = self
            .log
            .range(SledLogStore::index_key(first)..)
            .map(|item| {
                let (key, value) =
                    item.map_err(|e| Box::new(StorageIOError::read_logs(to_any_error(e))))?;
                SledLogStore::deserialize_entry_at(&key, &value).map_err(Box::new)
            });
        Ok((committed, entries))
    }

    pub(crate) fn read(&self) -> Result<Option<LogId<u64>>, Box<StorageIOError<u64>>> {
        Ok(
            SledLogStore::load_meta::<Option<LogId<u64>>>(&self.meta, META_COMMITTED)
                .map_err(Box::new)?
                .unwrap_or(None),
        )
    }

    pub(crate) fn read_purged(&self) -> Result<Option<LogId<u64>>, String> {
        SledLogStore::load_meta(&self.meta, META_LAST_PURGED).map_err(|error| error.to_string())
    }
}

/// Counts of entries cleared by [`SledLogStore::reset`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResetCounts {
    /// Entries removed from the `log` tree, when counted.
    ///
    /// Atomic directory replacement does not open sled, so normal reset
    /// reports `None` here rather than taking sled's exclusive directory lock.
    pub log_entries: Option<u64>,
    /// Keys removed from the `meta` tree (vote / committed / last_purged), when counted.
    pub meta_keys: Option<u64>,
    /// Previous raft directory retained for rollback/debugging.
    pub backup_path: Option<PathBuf>,
}

/// A tagged log entry whose format byte this build does not know: written by
/// a newer build. Refused, never read as one of the known layouts.
#[derive(Debug)]
struct UnsupportedEntryFormat(u8);

impl std::fmt::Display for UnsupportedEntryFormat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "unsupported entry format version {}; this build reads {} and {}",
            self.0,
            super::entry_frame::FORMAT_PRE_CHAR_WIDTH,
            super::entry_frame::FORMAT_CHAR_WIDTH
        )
    }
}

impl std::error::Error for UnsupportedEntryFormat {}

/// A persisted log entry whose bytes no decode path understands —
/// written by a build with an incompatible wire layout.
///
/// The Display text is what reaches the operator inside openraft's
/// `Fatal` at startup, so it names the index, the blast radius, and the
/// recovery tooling instead of a bare bincode message.
#[derive(Debug)]
struct UnreadableLogEntry {
    index: Option<u64>,
    detail: String,
}

impl std::fmt::Display for UnreadableLogEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.index {
            Some(index) => write!(f, "raft log entry {index} is unreadable")?,
            None => f.write_str("a raft log entry with a malformed key is unreadable")?,
        }
        write!(
            f,
            " ({}): the entry was written by a build with an incompatible wire \
             layout. The metadata plane is down (no DDL replication or membership \
             changes; /readyz reports not-ready) while CQL continues to serve. \
             Recover: stop this node, run `ferrosa-ctl raft log-inspect --data-dir \
             <raft-dir>` to map the damage, then `ferrosa-ctl raft log-truncate \
             --data-dir <raft-dir> --from <first-bad-index>` to drop the unreadable \
             tail (or `ferrosa-ctl raft reset` to resync everything from the \
             leader). See specs/implemented/bug-raft-log-bincode-format-instability.md",
            self.detail
        )
    }
}

impl std::error::Error for UnreadableLogEntry {}

/// One undecodable entry found by [`SledLogStore::inspect`].
#[derive(Debug, Clone, Serialize)]
pub struct UndecodableEntry {
    /// Log index (from the sled key).
    pub index: u64,
    /// Decode error text.
    pub error: String,
    /// Hex of the first bytes of the on-disk value, for drift forensics.
    pub preview_hex: String,
}

/// Offline report over a node's persisted raft log
/// (`ferrosa-ctl raft log-inspect`).
#[derive(Debug, Clone, Serialize)]
pub struct LogInspection {
    /// Persisted vote (term, voted-for), if any.
    pub vote: Option<Vote<u64>>,
    /// Persisted committed marker, if any.
    pub committed: Option<LogId<u64>>,
    /// Purge point — entries at or below this are snapshot-covered.
    pub last_purged: Option<LogId<u64>>,
    /// Entries present in the log tree.
    pub total_entries: u64,
    /// Entries that decode with the current build.
    pub decoded_entries: u64,
    /// Entries no decode path understands.
    pub undecodable_count: u64,
    /// Lowest index present.
    pub first_index: Option<u64>,
    /// Highest index present.
    pub last_index: Option<u64>,
    /// The lowest-index undecodable entry — the `--from` for log-truncate.
    pub first_undecodable: Option<UndecodableEntry>,
}

/// Outcome of [`SledLogStore::truncate_from`]
/// (`ferrosa-ctl raft log-truncate`).
#[derive(Debug, Clone, Serialize)]
pub struct TruncateReport {
    /// Entries removed.
    pub removed_entries: u64,
    /// Lowest removed index.
    pub first_removed_index: Option<u64>,
    /// Highest index remaining in the log, if any.
    pub new_last_index: Option<u64>,
    /// Committed marker before truncation.
    pub committed_before: Option<LogId<u64>>,
    /// Committed marker after clamping to the surviving log/purge point.
    pub committed_after: Option<LogId<u64>>,
}

/// Backoff schedule and total budget for the sled directory-lock retry.
///
/// `DEFAULT` is exactly `origin/main`'s production retry: 10 attempts, a fixed
/// 50 ms apart (about 450 ms of sleeping). Production must not wait longer:
/// during cluster formation `SledLogStore::new` can hit a raft dir whose lock
/// another in-process handle really holds (t_e67af7e7), and a long wait there
/// makes Raft miss its leader window (CL-Tsledrevert). Tests that must
/// outlast a slow release use the test-only `TEST_LONG` instead.
#[derive(Debug, Clone, Copy)]
struct LockRetryPolicy {
    initial: Duration,
    max_backoff: Duration,
    /// Wall-clock cap on total waiting.
    budget: Duration,
    /// Cap on open attempts, including the first.
    max_attempts: u32,
}

impl LockRetryPolicy {
    /// Main's retry: 10 attempts, fixed 50 ms interval.
    const DEFAULT: Self = Self {
        initial: Duration::from_millis(50),
        max_backoff: Duration::from_millis(50),
        budget: Duration::from_millis(500),
        max_attempts: 10,
    };

    /// Test-only: exponential backoff under a 10 s budget, so event-synced
    /// tests never race the budget under load. Never used by production.
    #[cfg(test)]
    const TEST_LONG: Self = Self {
        initial: Duration::from_millis(10),
        max_backoff: Duration::from_millis(250),
        budget: Duration::from_secs(10),
        max_attempts: u32::MAX,
    };
}

/// Production's attempt cap before the sled directory-lock retry gives up —
/// `LockRetryPolicy::DEFAULT.max_attempts`.
///
/// Exposed so the controller's log-store recovery test can tell the give-up
/// apart from the recovery's first re-open: `open_sled_db_with_policy` counts
/// attempts PER CALL, so the recovery's new open starts again at 1. The
/// (cap + 1)-th contention notification therefore marks the recovery's first
/// attempt, whatever the production cap becomes.
///
/// Test-only: nothing in the library reads it, so a plain `--lib` build would
/// otherwise dead-code it under `-D warnings`.
#[cfg(test)]
pub(crate) const SLED_OPEN_ATTEMPTS_BEFORE_GIVE_UP: u32 = LockRetryPolicy::DEFAULT.max_attempts;

#[cfg(test)]
type ContentionHook = std::rc::Rc<dyn Fn(u32)>;

#[cfg(test)]
thread_local! {
    /// Test-only observation point, called on the opening thread after each
    /// lock-contention attempt, so tests can release the holder on an event.
    static CONTENTION_HOOK: std::cell::RefCell<Option<ContentionHook>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn notify_contention_hook(attempt: u32) {
    let hook = CONTENTION_HOOK.with(|h| h.borrow().clone());
    if let Some(hook) = hook {
        hook(attempt);
    }
}

/// Install the test seam from outside this module: `open_raft_log_store_*` runs
/// on the caller's thread, so a test driving a transition can observe the
/// contention it causes without sleeping at the open site.
#[cfg(test)]
pub(crate) fn set_contention_hook(hook: impl Fn(u32) + 'static) {
    CONTENTION_HOOK.with(|h| *h.borrow_mut() = Some(std::rc::Rc::new(hook)));
}

/// Remove the observer installed by [`set_contention_hook`].
#[cfg(test)]
pub(crate) fn clear_contention_hook() {
    CONTENTION_HOOK.with(|h| *h.borrow_mut() = None);
}

#[allow(clippy::result_large_err)] // StorageIOError is 224 bytes — dictated by openraft
impl SledLogStore {
    /// Open (or create) a log store at the given filesystem `path`.
    ///
    /// Retries briefly through **transient** directory-lock contention. sled
    /// takes an exclusive `flock` on the data dir and surfaces contention as an
    /// `Io` "could not acquire lock" error (`EWOULDBLOCK`/`EAGAIN`). That fires
    /// on a millisecond-scale race — a just-exited handle still releasing, or
    /// (seen in CI) heavy parallel I/O making `flock` momentarily return
    /// `Resource temporarily unavailable` even on a fresh dir. Failing the open
    /// on such a transient is wrong, so we retry under
    /// `LockRetryPolicy::DEFAULT` (main's 10 attempts, 50 ms apart). A **genuinely** held lock (a
    /// live node already running on this dir) is held for the node's whole
    /// lifetime, so a real dual-open conflict still surfaces the error.
    pub fn new(path: &Path) -> Result<Self, sled::Error> {
        Self::new_with_policy(path, LockRetryPolicy::DEFAULT)
    }

    /// [`Self::new`] under an explicit retry policy (the test seam).
    fn new_with_policy(path: &Path, policy: LockRetryPolicy) -> Result<Self, sled::Error> {
        let db = Self::open_sled_db_with_policy(path, policy)?;
        let log = db.open_tree("log")?;
        let meta = db.open_tree("meta")?;
        Ok(Self {
            db,
            log,
            meta,
            durable_applied: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
            recovery_admission: std::sync::Arc::new(super::quarantine::RecoveryAdmission::new()),
            flusher: GroupFlusher::spawn(FsyncDelay::for_path(path)).map_err(sled::Error::Io)?,
            staged: StagedEntries::default(),
            saved_committed: Default::default(),
            fsync_delay: FsyncDelay::for_path(path),
        })
    }

    /// Share the controller's online recovery fence with log-purge publication.
    pub fn set_recovery_admission(
        &mut self,
        admission: std::sync::Arc<super::quarantine::RecoveryAdmission>,
    ) {
        self.recovery_admission = admission;
    }

    #[cfg(test)]
    pub(crate) fn shares_recovery_admission(
        &self,
        expected: &std::sync::Arc<super::quarantine::RecoveryAdmission>,
    ) -> bool {
        std::sync::Arc::ptr_eq(&self.recovery_admission, expected)
    }

    /// Share this store's durable-applied watermark with the state machine.
    ///
    /// The state machine raises it after each fsynced snapshot; this store
    /// reads it to bound `purge`. They must be the same cell, which is why it
    /// is handed over at construction rather than passed per call -- openraft
    /// owns the two halves separately once Raft is running.
    pub(crate) fn committed_reader(&self) -> CommittedLogReader {
        CommittedLogReader {
            meta: self.meta.clone(),
            log: self.log.clone(),
        }
    }

    /// Shared durable-snapshot watermark used to bound log purging.
    pub fn durable_applied_handle(&self) -> std::sync::Arc<std::sync::atomic::AtomicU64> {
        self.durable_applied.clone()
    }

    /// Open a sled `Db` at `path`, retrying through **transient** directory-lock
    /// contention under `LockRetryPolicy::DEFAULT` (10 attempts, 50 ms apart,
    /// about 500 ms, as on `origin/main`).
    ///
    /// The single transient-lock retry primitive: used by [`Self::new`] and the
    /// offline tooling, and exposed (`pub`) for tools/tests that need the raw
    /// `sled::Db`. Dropping a sled `Db` flushes and joins its threads, which
    /// under heavy I/O can take seconds while the directory stays locked,
    /// hence the generous budget. A genuinely-held lock (a live node on this
    /// dir) outlasts any budget, so a real dual-open conflict still surfaces a
    /// typed `WouldBlock` error carrying the waited duration. The budget stays
    /// short on purpose: see `LockRetryPolicy`.
    pub fn open_sled_db_with_lock_retry(path: &Path) -> Result<sled::Db, sled::Error> {
        Self::open_sled_db_with_policy(path, LockRetryPolicy::DEFAULT)
    }

    /// Retry loop behind [`Self::open_sled_db_with_lock_retry`]. Logs the edges
    /// only: first contention, then recovered or given up, each with the
    /// waited duration. Terminates: each iteration returns or consumes budget,
    /// checked against a monotonic clock.
    fn open_sled_db_with_policy(
        path: &Path,
        policy: LockRetryPolicy,
    ) -> Result<sled::Db, sled::Error> {
        let started = std::time::Instant::now();
        let mut backoff = policy.initial;
        let mut attempt: u32 = 0;
        loop {
            attempt += 1;
            let err = match sled::open(path) {
                Ok(db) => {
                    if attempt > 1 {
                        tracing::info!(
                            path = %path.display(),
                            attempts = attempt,
                            waited_ms = started.elapsed().as_millis() as u64,
                            "sled directory lock acquired after transient contention"
                        );
                    }
                    return Ok(db);
                }
                Err(err) => err,
            };
            if !Self::is_lock_contention(&err) {
                return Err(err);
            }
            if attempt == 1 {
                tracing::warn!(
                    path = %path.display(),
                    error = %err,
                    "sled open hit a transient directory lock; retrying with backoff"
                );
            }
            #[cfg(test)]
            notify_contention_hook(attempt);
            let waited = started.elapsed();
            let remaining = policy.budget.checked_sub(waited).filter(|r| !r.is_zero());
            let Some(remaining) = remaining.filter(|_| attempt < policy.max_attempts) else {
                return Err(Self::lock_gave_up(path, attempt, waited, &err));
            };
            std::thread::sleep(backoff.min(remaining));
            backoff = (backoff * 2).min(policy.max_backoff);
        }
    }

    /// Log and build the typed `WouldBlock` error for an exhausted budget.
    fn lock_gave_up(
        path: &Path,
        attempts: u32,
        waited: Duration,
        cause: &sled::Error,
    ) -> sled::Error {
        tracing::error!(
            path = %path.display(),
            attempts,
            waited_ms = waited.as_millis() as u64,
            error = %cause,
            "sled directory lock still held; giving up"
        );
        sled::Error::Io(std::io::Error::new(
            std::io::ErrorKind::WouldBlock,
            format!(
                "could not acquire lock on {} after {attempts} attempts over {waited:?}: {cause}",
                path.display()
            ),
        ))
    }

    /// Open a store for **offline** operator tooling (`inspect` /
    /// `truncate_from`). Same transient-lock retry as [`Self::new`]; kept as a
    /// named entry point for the offline tools.
    fn open_offline(path: &Path) -> Result<Self, sled::Error> {
        Self::new(path)
    }

    /// [`Self::open_offline`] under an explicit retry policy (test seam).
    #[cfg(test)]
    fn open_offline_with_policy(path: &Path, policy: LockRetryPolicy) -> Result<Self, sled::Error> {
        Self::new_with_policy(path, policy)
    }

    /// True only for the transient "directory lock already held" condition,
    /// not a real corruption/IO fault. sled wraps the OS `EWOULDBLOCK` as
    /// `ferrosa_common::ErrorKind::Io` whose message contains "could not acquire lock".
    ///
    /// `pub(crate)`: the controller's post-give-up recovery
    /// (`open_raft_log_store_with_recovery`) must tell a transient
    /// in-process lock contention from a real fault before it re-opens.
    pub(crate) fn is_lock_contention(err: &sled::Error) -> bool {
        match err {
            sled::Error::Io(io) => {
                io.kind() == std::io::ErrorKind::WouldBlock
                    || io.to_string().contains("could not acquire lock")
            }
            _ => false,
        }
    }

    /// Internal helper for `append` that does the actual sled work. Split
    /// out so the public `append` can route both success and failure
    /// through `LogFlushed::log_io_completed` (W1.19a). Test code can
    /// also exercise the error path here directly without needing to
    /// construct a `LogFlushed` callback (which has a `pub(crate)`
    /// constructor inside openraft).
    #[cfg(test)]
    pub(crate) async fn append_recovery_fixture(
        &mut self,
        entries: Vec<Entry<FerrosRaftConfig>>,
    ) -> Result<(), StorageError<u64>> {
        self.append_inner(entries).await
    }

    /// Test seam: punch a hole at `index`, the shape a lost write leaves.
    #[cfg(test)]
    pub(crate) fn remove_entry_for_test(&self, index: u64) -> Result<(), sled::Error> {
        self.log.remove(Self::index_key(index)).map(|_| ())
    }

    /// Append `entries` and report their durability to `durable`.
    ///
    /// `durable` is openraft's `LogFlushed` in production: once it reports
    /// `Ok`, Raft counts the entries as persisted on this node (a follower
    /// acks them, a leader counts itself toward the quorum), so it must
    /// never fire before they would survive a crash. Every error path still
    /// fires it (W1.19a), with `Err`, so the Raft loop never waits on a
    /// callback that is never sent.
    async fn append_reporting<I>(
        &mut self,
        entries: I,
        durable: impl FnOnce(std::io::Result<()>) + Send + 'static,
    ) -> Result<(), StorageError<u64>>
    where
        I: IntoIterator<Item = Entry<FerrosRaftConfig>> + Send,
        I::IntoIter: Send,
    {
        let durable: Box<dyn FnOnce(std::io::Result<()>) + Send> = Box::new(durable);
        let entries: Vec<Entry<FerrosRaftConfig>> = entries.into_iter().collect();
        let rows = match Self::rows_of(&entries) {
            Ok(rows) => rows,
            Err(e) => {
                durable(Err(std::io::Error::other(format!(
                    "log append failed: {e}"
                ))));
                return Err(e);
            }
        };
        // Readable from here on (openraft's contract for `append`), before
        // sled holds them. The log-IO thread writes the batch, marks them
        // written in the tail, and fires `durable` after the flush. Nothing
        // here waits for the disk, so the Raft core keeps serving while a
        // flush is in progress (forge t_389eb8b4).
        let written: Vec<LogId<u64>> = entries.iter().map(|e| e.log_id).collect();
        staged_lock(&self.staged).accept(entries);
        let append = AppendWork {
            log: self.log.clone(),
            rows,
            written,
            staged: self.staged.clone(),
        };
        self.flusher
            .submit(FlushRequest {
                db: self.db.clone(),
                stage: Some(Work::Append(append)),
                needs_flush: true,
                durable,
            })
            .await;
        Ok(())
    }

    /// Each entry's log key and serialized value.
    // openraft's StorageError is third-party; this is the metadata Raft log, not the data path.
    #[allow(clippy::result_large_err)]
    fn rows_of(entries: &[Entry<FerrosRaftConfig>]) -> Result<Vec<LogRow>, StorageError<u64>> {
        entries
            .iter()
            .map(|entry| {
                Ok((
                    Self::index_key(entry.log_id.index),
                    Self::serialize_entry(entry)?,
                ))
            })
            .collect()
    }

    #[cfg(test)]
    // openraft's StorageError is third-party; this is the metadata Raft log, not the data path.
    #[allow(clippy::result_large_err)]
    fn batch_of(entries: &[Entry<FerrosRaftConfig>]) -> Result<sled::Batch, StorageError<u64>> {
        let mut batch = sled::Batch::default();
        for (key, value) in Self::rows_of(entries)? {
            batch.insert(&key, value);
        }
        Ok(batch)
    }

    /// Test fixture: stage entries with no durability report (fixtures that
    /// build a log for recovery tests). Production appends go through
    /// [`Self::append_reporting`].
    #[cfg(test)]
    async fn append_inner<I>(&mut self, entries: I) -> Result<(), StorageError<u64>>
    where
        I: IntoIterator<Item = Entry<FerrosRaftConfig>> + Send,
        I::IntoIter: Send,
    {
        let entries: Vec<_> = entries.into_iter().collect();
        let batch = Self::batch_of(&entries)?;

        // Run sled disk IO on a blocking thread so the async Raft runtime
        // stays responsive for heartbeat processing.
        let log = self.log.clone();
        ferrosa_net::task_pool::TaskPool::current("raft-log-store")
            .spawn_blocking(move || -> Result<(), Box<StorageIOError<u64>>> {
                log.apply_batch(batch)
                    .map_err(|e| Box::new(StorageIOError::write_logs(to_any_error(e))))?;
                Ok(())
            })
            .await
            .await
            .map_err(|e| StorageIOError::write_logs(to_any_error(e)))?
            .map_err(|e| *e)?;

        Ok(())
    }

    /// Wipe a stopped node's persisted Raft state at `path`.
    ///
    /// Atomically renames the existing raft directory aside, recreates an
    /// empty directory at the original path, and returns the backup path. This
    /// deliberately does not open sled, so reset itself does not acquire sled's
    /// exclusive database lock and callers can immediately reopen a fresh store.
    ///
    /// # Safety
    ///
    /// The node must be stopped before reset. Do not run this against a live
    /// process: POSIX filesystems may allow renaming a directory that another
    /// process still has open.
    ///
    /// Only uncommitted writes — those Raft never replicated to a quorum —
    /// can be lost. By Raft's durability guarantee, committed writes survive
    /// on the remaining majority and are replayed back to this node.
    pub fn reset(path: &Path) -> Result<ResetCounts, sled::Error> {
        let backup_path = if path.exists() {
            let backup = Self::unique_reset_backup_path(path);
            fs::rename(path, &backup).map_err(sled::Error::Io)?;
            if let Err(err) = fs::create_dir_all(path) {
                if let Err(restore_err) = fs::rename(&backup, path) {
                    tracing::error!(
                        path = %path.display(),
                        backup = %backup.display(),
                        error = %restore_err,
                        "raft log reset could not move the old log back; it is at the backup path"
                    );
                }
                return Err(sled::Error::Io(err));
            }
            Some(backup)
        } else {
            fs::create_dir_all(path).map_err(sled::Error::Io)?;
            None
        };

        Ok(ResetCounts {
            log_entries: None,
            meta_keys: None,
            backup_path,
        })
    }

    /// Offline scan of a stopped node's raft log: decode every entry with
    /// the current build and report what is readable, what is not, and
    /// where the damage starts.
    ///
    /// Opens sled via `open_offline`: a brief transient lock (a just-exited
    /// node still releasing the directory lock) is retried, but a genuinely
    /// held lock — the node is still running — surfaces loudly. Never inspect
    /// a live store.
    pub fn inspect(path: &Path) -> Result<LogInspection, Box<dyn std::error::Error + Send + Sync>> {
        let store = Self::open_offline(path)?;

        let vote = Self::load_meta::<Vote<u64>>(&store.meta, META_VOTE)?;
        let committed =
            Self::load_meta::<Option<LogId<u64>>>(&store.meta, META_COMMITTED)?.unwrap_or(None);
        let last_purged = Self::load_meta::<LogId<u64>>(&store.meta, META_LAST_PURGED)?;

        let mut report = LogInspection {
            vote,
            committed,
            last_purged,
            total_entries: 0,
            decoded_entries: 0,
            undecodable_count: 0,
            first_index: None,
            last_index: None,
            first_undecodable: None,
        };

        for item in store.log.iter() {
            let (k, v) = item?;
            let index = Self::index_from_key(&k)
                .ok_or_else(|| format!("malformed log key ({} bytes; expected 8)", k.len()))?;
            report.total_entries += 1;
            report.first_index.get_or_insert(index);
            report.last_index = Some(index);

            match Self::deserialize_entry(&v) {
                Ok(_) => report.decoded_entries += 1,
                Err(e) => {
                    report.undecodable_count += 1;
                    if report.first_undecodable.is_none() {
                        report.first_undecodable = Some(UndecodableEntry {
                            index,
                            error: e.to_string(),
                            preview_hex: hex_preview(&v, 16),
                        });
                    }
                }
            }
        }

        Ok(report)
    }

    /// Offline removal of all log entries with index >= `from_index` from a
    /// stopped node's raft log, clamping the committed marker to the
    /// surviving log (or the purge point if the log empties).
    ///
    /// This is the recovery path for format-drift damage: the snapshot
    /// covers state through `last_purged`, the unreadable tail is
    /// discarded, and the cluster re-forms from the snapshot. Entries
    /// removed here that were committed are lost from the metadata plane —
    /// callers (ferrosa-ctl) must require explicit operator confirmation.
    pub fn truncate_from(
        path: &Path,
        from_index: u64,
    ) -> Result<TruncateReport, Box<dyn std::error::Error + Send + Sync>> {
        let store = Self::open_offline(path)?;

        let committed_before = Self::load_meta::<Option<LogId<u64>>>(&store.meta, META_COMMITTED)
            .map_err(|e| format!("reading committed marker: {e}"))?
            .unwrap_or(None);
        let last_purged = Self::load_meta::<LogId<u64>>(&store.meta, META_LAST_PURGED)
            .map_err(|e| format!("reading last_purged marker: {e}"))?;

        // Collect doomed keys first so the report is exact.
        let mut doomed = Vec::new();
        for item in store.log.range(Self::index_key(from_index)..) {
            let (k, _v) = item?;
            doomed.push(k);
        }
        let removed_entries = doomed.len() as u64;
        let first_removed_index = doomed.first().and_then(|k| Self::index_from_key(k));

        let mut batch = sled::Batch::default();
        for key in doomed {
            batch.remove(key);
        }
        store.log.apply_batch(batch)?;

        // The committed marker must not point past the surviving log: openraft
        // would otherwise wait on entries that no longer exist. Clamp to the
        // new last entry, falling back to the snapshot-covered purge point.
        let new_last = match store.log.last()? {
            Some((k, v)) => Some(Self::deserialize_entry_at(&k, &v).map_err(|e| {
                format!(
                    "entry below the truncation point is also unreadable — rerun \
                     log-inspect and truncate from the first bad index: {e}"
                )
            })?),
            None => None,
        };
        let new_last_log_id = new_last.map(|e| e.log_id);
        let new_last_index = new_last_log_id.map(|id| id.index);

        let committed_after = match committed_before {
            Some(c) if c.index >= from_index => new_last_log_id.or(last_purged),
            other => other,
        };
        Self::save_meta(&store.meta, META_COMMITTED, &committed_after)?;
        store.db.flush()?;

        Ok(TruncateReport {
            removed_entries,
            first_removed_index,
            new_last_index,
            committed_before,
            committed_after,
        })
    }

    // -- helpers ----------------------------------------------------------

    fn unique_reset_backup_path(path: &Path) -> PathBuf {
        let parent = path.parent().unwrap_or_else(|| Path::new("."));
        let name = path.file_name().and_then(|s| s.to_str()).unwrap_or("raft");
        let pid = std::process::id();
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();

        for attempt in 0..u32::MAX {
            let candidate = parent.join(format!("{name}.reset-{pid}-{nanos}-{attempt}"));
            if !candidate.exists() {
                return candidate;
            }
        }

        parent.join(format!("{name}.reset-{pid}-{nanos}"))
    }

    fn index_key(index: u64) -> [u8; 8] {
        index.to_be_bytes()
    }

    /// Recover the entry index from a log-tree key (big-endian u64).
    fn index_from_key(key: &[u8]) -> Option<u64> {
        key.try_into().ok().map(u64::from_be_bytes)
    }

    /// Magic prefix that disambiguates log-entry framings (W1.19c).
    ///
    /// Legacy entries (pre-Sprint-1) are bare bincoded `Entry`s that
    /// start with a `LogId.term: u64` little-endian byte.  A bincoded
    /// term value of `0x46` (chr 'F') is theoretically possible but
    /// vanishingly unlikely in steady state — and the second byte of
    /// 'F' would have to be 'R' (`0x52`), then 'E' (`0x45`), which
    /// would require term equal to `0x3145_5246` (little-endian
    /// `0x31 0x45 0x52 0x46`), a value above 800 million.  No real
    /// cluster reaches this.  We use the four magic bytes as a
    /// definitive "current-format" marker.
    const ENTRY_MAGIC: [u8; 4] = super::entry_frame::ENTRY_MAGIC;

    /// Frame `entry` as `FRE1` + format byte + bincode.
    ///
    /// The body is written in v0.41.4's layout (format `1`) whenever that
    /// loses nothing, so a node rolled back to v0.41.4 reads it; only an entry
    /// with a `char(n)` column is written in the `char_width` layout
    /// (format `2`), which v0.41.4 refuses by name rather than misreads.
    fn serialize_entry(entry: &Entry<FerrosRaftConfig>) -> Result<Vec<u8>, StorageIOError<u64>> {
        use ferrosa_schema::metadata::column::char_width_wire::ColumnLayout;
        let (payload, layout) = crate::config::cluster_config_wire::serialize_compatible(entry)
            .map_err(|e| StorageIOError::write_logs(to_any_error(e)))?;
        let format = super::entry_frame::format_byte(layout == ColumnLayout::CharWidth);
        let mut out = Vec::with_capacity(payload.len() + super::entry_frame::TAGGED_HEADER_LEN);
        out.extend_from_slice(&Self::ENTRY_MAGIC);
        out.push(format);
        out.extend_from_slice(&payload);
        Ok(out)
    }

    /// Decode a stored entry in the layout its frame names.
    ///
    /// - format `2`: the `char_width` layout, and nothing else.
    /// - format `1`: v0.41.4's layout; then 0.35.x's (whose entries carry the
    ///   same byte); then, logged loudly, the `char_width` layout, which only
    ///   unreleased builds between `char_width` landing and this fix wrote
    ///   under format `1`.
    /// - any other format byte: refused by name.
    /// - no magic: a bare pre-Sprint-1 entry, every layout newest first.
    ///
    /// When no layout reads, the error is the expected layout's (the first).
    fn deserialize_entry(bytes: &[u8]) -> Result<Entry<FerrosRaftConfig>, StorageIOError<u64>> {
        use super::entry_frame::{classify, EntryFrame, TAGGED_HEADER_LEN};
        use crate::config::cluster_config_wire::{decode_in_layouts, RecordLayout};
        const WHAT: &str = "raft log entry";
        let tagged_body = || {
            crate::config::cluster_config_wire::deserialize_bounded(&bytes[TAGGED_HEADER_LEN..])
                .map_err(|e| StorageIOError::read_logs(to_any_error(e)))
        };
        match classify(bytes) {
            EntryFrame::CharWidth => decode_in_layouts(WHAT, &[RecordLayout::Current], tagged_body),
            EntryFrame::PreCharWidth => decode_in_layouts(
                WHAT,
                &[
                    RecordLayout::PreCharWidth,
                    RecordLayout::V035,
                    RecordLayout::Current,
                ],
                tagged_body,
            ),
            EntryFrame::Unsupported(format) => Err(StorageIOError::read_logs(to_any_error(
                UnsupportedEntryFormat(format),
            ))),
            EntryFrame::Bare => decode_in_layouts(WHAT, &RecordLayout::UNTAGGED_ORDER, || {
                Self::deserialize_bare_entry(bytes)
            }),
        }
    }

    /// A bare bincoded `Entry` (no frame), with a fall-through to the
    /// pre-UpdateNodeInfo schema for entries written by older ferrosa builds.
    fn deserialize_bare_entry(
        bytes: &[u8],
    ) -> Result<Entry<FerrosRaftConfig>, StorageIOError<u64>> {
        match crate::config::cluster_config_wire::deserialize_bounded(bytes) {
            Ok(entry) => Ok(entry),
            Err(current_err) => {
                match crate::config::cluster_config_wire::deserialize_bounded::<
                    openraft::Entry<LegacyFerrosRaftConfigPreUpdateNodeInfo>,
                >(bytes)
                {
                    Ok(entry) => Ok(convert_legacy_entry_pre_update_node_info(entry)),
                    Err(_) => Err(StorageIOError::read_logs(to_any_error(current_err))),
                }
            }
        }
    }

    /// [`Self::deserialize_entry`] with the entry index threaded into the
    /// error so the operator-facing fatal names what is damaged and how to
    /// recover (bug-raft-log-bincode-format-instability item 4).
    fn deserialize_entry_at(
        key: &[u8],
        bytes: &[u8],
    ) -> Result<Entry<FerrosRaftConfig>, StorageIOError<u64>> {
        Self::deserialize_entry(bytes).map_err(|e| {
            StorageIOError::read_logs(to_any_error(UnreadableLogEntry {
                index: Self::index_from_key(key),
                detail: e.to_string(),
            }))
        })
    }

    /// The `LogId` of the entry stored at `index`, if it is still present.
    ///
    /// A clamped purge has to name a real `LogId`, not just an index -- the
    /// term at the clamp point is not necessarily the term of the purge
    /// request that was refused.
    fn log_id_at(&self, index: u64) -> Result<Option<LogId<u64>>, StorageIOError<u64>> {
        if let Some(log_id) = staged_lock(&self.staged).log_id_at(index) {
            return Ok(Some(log_id));
        }
        let key = Self::index_key(index);
        match self
            .log
            .get(key)
            .map_err(|e| StorageIOError::read_logs(to_any_error(e)))?
        {
            Some(bytes) => Ok(Some(
                Self::deserialize_entry_at(&Self::index_key(index), &bytes)?.log_id,
            )),
            None => Ok(None),
        }
    }

    fn save_meta<T: serde::Serialize>(
        meta: &sled::Tree,
        key: &[u8],
        value: &T,
    ) -> Result<(), StorageIOError<u64>> {
        let bytes =
            bincode::serialize(value).map_err(|e| StorageIOError::write(to_any_error(e)))?;
        meta.insert(key, bytes)
            .map_err(|e| StorageIOError::write(to_any_error(e)))?;
        Ok(())
    }

    fn load_meta<T: serde::de::DeserializeOwned>(
        meta: &sled::Tree,
        key: &[u8],
    ) -> Result<Option<T>, StorageIOError<u64>> {
        match meta
            .get(key)
            .map_err(|e| StorageIOError::read(to_any_error(e)))?
        {
            Some(bytes) => {
                let val = bincode::deserialize(&bytes)
                    .map_err(|e| StorageIOError::read(to_any_error(e)))?;
                Ok(Some(val))
            }
            None => Ok(None),
        }
    }

    /// Return the persisted `last_purged_log_id`, if any.
    ///
    /// Used during startup recovery: if the state machine's `last_applied` is
    /// `None` (e.g., after an OOM kill lost the in-memory state), the purge
    /// point serves as a safe baseline — entries can only be purged after
    /// they've been applied and snapshotted.
    pub fn last_purged_log_id(&self) -> Result<Option<LogId<u64>>, StorageIOError<u64>> {
        Self::load_meta(&self.meta, META_LAST_PURGED)
    }

    /// The first hole in this log's surviving index range, if any.
    ///
    /// openraft requires a Raft log to be CONTIGUOUS above its purge point:
    /// entries are appended in order, so an absent index between two present ones
    /// means entries were lost rather than never written. openraft then dies at
    /// boot with `try to get log at index N but got None`, which names an index
    /// and no cause -- the shape that stranded node2 on 2026-10-14, where entries
    /// 48182..=49871 were absent while the log otherwise spanned 46864..50870.
    ///
    /// Absence at or below `last_purged` is deliberate and is NOT a hole: those
    /// entries were deleted on purpose once a snapshot covered them. Only absence
    /// ABOVE that point -- a jump between two present indices, or a first entry
    /// sitting past the purge point -- is loss.
    ///
    /// Returns the first such hole as an inclusive `(from, to)` index range.
    pub fn log_gap(&self) -> Result<Option<(u64, u64)>, StorageIOError<u64>> {
        let purge_point = self.last_purged_log_id()?.map(|log_id| log_id.index);
        let mut previous: Option<u64> = None;

        for item in self.log.iter() {
            let (key, _value) = item.map_err(|e| StorageIOError::read_logs(to_any_error(e)))?;
            let Some(index) = Self::index_from_key(&key) else {
                continue;
            };
            match previous {
                // Below the purge point, absence is deliberate, so only an entry
                // sitting ABOVE it can reveal loss at the head of the range.
                None => {
                    if let Some(purged) = purge_point.filter(|purged| index > purged + 1) {
                        return Ok(Some((purged + 1, index - 1)));
                    }
                }
                Some(previous) if index != previous + 1 => {
                    return Ok(Some((previous + 1, index - 1)));
                }
                Some(_) => {}
            }
            previous = Some(index);
        }

        Ok(None)
    }

    /// Scan all log entries for the last `Membership` payload.
    ///
    /// Used during recovery when the state machine lost `last_membership`
    /// (e.g., after OOM kill). Walks the entire log backwards and returns
    /// the most recent membership entry, if any.
    pub fn find_last_membership(
        &self,
    ) -> Result<Option<openraft::StoredMembership<u64, openraft::BasicNode>>, StorageIOError<u64>>
    {
        use openraft::EntryPayload;
        // Iterate backwards (last entry first) through the log.
        for item in self.log.iter().rev() {
            let (k, v) = item.map_err(|e| StorageIOError::read_logs(to_any_error(e)))?;
            let entry = Self::deserialize_entry_at(&k, &v)?;
            if let EntryPayload::Membership(membership) = entry.payload {
                return Ok(Some(openraft::StoredMembership::new(
                    Some(entry.log_id),
                    membership,
                )));
            }
        }
        Ok(None)
    }

    /// Reconstruct committed topology state from normal Raft log entries.
    ///
    /// This is the restart fallback when the state-machine snapshot is absent
    /// or stale: we replay only topology-affecting commands from oldest to
    /// newest and rebuild the committed member/token view.
    pub fn recover_topology_state(&self) -> Result<RecoveredTopology, StorageIOError<u64>> {
        use openraft::EntryPayload;

        let mut members = BTreeMap::new();
        let mut token_map = BTreeMap::new();

        for item in self.log.iter() {
            let (k, v) = item.map_err(|e| StorageIOError::read_logs(to_any_error(e)))?;
            let entry = Self::deserialize_entry_at(&k, &v)?;
            let EntryPayload::Normal(cmd) = entry.payload else {
                continue;
            };

            match cmd.op {
                RaftOp::JoinNode(node) | RaftOp::UpdateNodeInfo(node) => {
                    members.insert(super::uuid_to_node_id(node.host_id), node);
                }
                RaftOp::LeaveNode { node_id } => {
                    members.remove(&node_id);
                    token_map.retain(|_, owner| *owner != node_id);
                }
                RaftOp::AssignTokens { node_id, tokens } => {
                    token_map.retain(|_, owner| *owner != node_id);
                    for token in tokens {
                        token_map.insert(token, node_id);
                    }
                }
                RaftOp::SetNodeState { node_id, state } => {
                    if let Some(node) = members.get_mut(&node_id) {
                        node.state = state;
                    }
                }
                _ => {}
            }
        }

        Ok(RecoveredTopology { members, token_map })
    }

    /// Return the last entry in the log, staged or in the log tree.
    ///
    /// Staged entries are the newest: appends are contiguous, and a truncate
    /// drops the staged entries it covers before it returns.
    fn last_entry_log_id(&self) -> Result<Option<LogId<u64>>, StorageIOError<u64>> {
        if let Some(log_id) = staged_lock(&self.staged).last() {
            return Ok(Some(log_id));
        }
        let last = self
            .log
            .last()
            .map_err(|e| StorageIOError::read_logs(to_any_error(e)))?;
        match last {
            Some((k, v)) => {
                let entry = Self::deserialize_entry_at(&k, &v)?;
                Ok(Some(entry.log_id))
            }
            None => Ok(None),
        }
    }
}

// ---------------------------------------------------------------------------
// RaftLogReader
// ---------------------------------------------------------------------------

impl RaftLogReader<FerrosRaftConfig> for SledLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + Send>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<FerrosRaftConfig>>, StorageError<u64>> {
        let raw_start = match range.start_bound() {
            std::ops::Bound::Included(&idx) | std::ops::Bound::Excluded(&idx) => Some(idx),
            std::ops::Bound::Unbounded => None,
        };
        let raw_end = match range.end_bound() {
            std::ops::Bound::Included(&idx) | std::ops::Bound::Excluded(&idx) => Some(idx),
            std::ops::Bound::Unbounded => None,
        };
        if let (Some(start), Some(end)) = (raw_start, raw_end) {
            if start > end {
                let error = std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("reversed Raft log range: start={start}, end={end}"),
                );
                return Err(StorageIOError::read_logs(to_any_error(error)).into());
            }
        }
        // The in-memory tail first: an entry leaves it only after sled holds
        // it, so an entry missing here is in sled by the time sled is read
        // below. Applying a committed entry and replicating read the newest
        // entries, which the tail usually holds; then sled is not read, and
        // a flush holding sled's lock cannot delay the core.
        let staged = staged_lock(&self.staged)
            .range((range.start_bound().cloned(), range.end_bound().cloned()));
        if Self::covers(&staged, &range) {
            return Ok(staged);
        }
        let start_bytes = match range.start_bound() {
            std::ops::Bound::Included(&idx) => std::ops::Bound::Included(Self::index_key(idx)),
            std::ops::Bound::Excluded(&idx) => std::ops::Bound::Excluded(Self::index_key(idx)),
            std::ops::Bound::Unbounded => std::ops::Bound::Unbounded,
        };
        let end_bytes = match range.end_bound() {
            std::ops::Bound::Included(&idx) => std::ops::Bound::Included(Self::index_key(idx)),
            std::ops::Bound::Excluded(&idx) => std::ops::Bound::Excluded(Self::index_key(idx)),
            std::ops::Bound::Unbounded => std::ops::Bound::Unbounded,
        };

        let mut entries = BTreeMap::new();
        for item in self.log.range((start_bytes, end_bytes)) {
            let (k, v) = item.map_err(|e| StorageIOError::read_logs(to_any_error(e)))?;
            let entry = Self::deserialize_entry_at(&k, &v)?;
            entries.insert(entry.log_id.index, entry);
        }
        // A staged entry is the newer copy of its index.
        for entry in staged {
            entries.insert(entry.log_id.index, entry);
        }
        Ok(entries.into_values().collect())
    }
}

impl SledLogStore {
    /// Do `staged` (ascending, from the staged map) hold every index of the
    /// bounded `range`? An unbounded or empty range is never covered.
    fn covers<RB: RangeBounds<u64>>(staged: &[Entry<FerrosRaftConfig>], range: &RB) -> bool {
        let first = match range.start_bound() {
            std::ops::Bound::Included(&idx) => idx,
            std::ops::Bound::Excluded(&idx) => idx.saturating_add(1),
            std::ops::Bound::Unbounded => return false,
        };
        let end_exclusive = match range.end_bound() {
            std::ops::Bound::Included(&idx) => idx.saturating_add(1),
            std::ops::Bound::Excluded(&idx) => idx,
            std::ops::Bound::Unbounded => return false,
        };
        let wanted = end_exclusive.saturating_sub(first);
        wanted > 0
            && staged.len() as u64 == wanted
            && staged.first().is_some_and(|e| e.log_id.index == first)
    }
}

// ---------------------------------------------------------------------------
// RaftLogStorage
// ---------------------------------------------------------------------------

impl openraft::storage::RaftLogStorage<FerrosRaftConfig> for SledLogStore {
    type LogReader = SledLogStore;

    async fn get_log_state(&mut self) -> Result<LogState<FerrosRaftConfig>, StorageError<u64>> {
        let last_purged: Option<LogId<u64>> = Self::load_meta(&self.meta, META_LAST_PURGED)?;

        let last_in_log = self.last_entry_log_id()?;

        let last_log_id = last_in_log.or(last_purged);

        Ok(LogState {
            last_purged_log_id: last_purged,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        // sled trees are cheaply cloneable (they share the inner Arc).
        SledLogStore {
            db: self.db.clone(),
            log: self.log.clone(),
            meta: self.meta.clone(),
            // Same cell, not a copy: a reader that purges must see the same
            // durable watermark the writer does.
            durable_applied: self.durable_applied.clone(),
            recovery_admission: std::sync::Arc::clone(&self.recovery_admission),
            flusher: self.flusher.clone(),
            staged: self.staged.clone(),
            saved_committed: self.saved_committed.clone(),
            fsync_delay: self.fsync_delay.clone(),
        }
    }

    async fn save_vote(&mut self, vote: &Vote<u64>) -> Result<(), StorageError<u64>> {
        let meta = self.meta.clone();
        let fsync_delay = self.fsync_delay.clone();
        let bytes =
            bincode::serialize(vote).map_err(|e| StorageIOError::write_vote(to_any_error(e)))?;
        ferrosa_net::task_pool::TaskPool::current("raft-log-store")
            .spawn_blocking(move || -> Result<(), Box<StorageIOError<u64>>> {
                meta.insert(META_VOTE, bytes)
                    .map_err(|e| Box::new(StorageIOError::write_vote(to_any_error(e))))?;
                meta.flush()
                    .map_err(|e| Box::new(StorageIOError::write_vote(to_any_error(e))))?;
                fsync_delay.apply();
                Ok(())
            })
            .await
            .await
            .map_err(|e| StorageIOError::write_vote(to_any_error(e)))?
            .map_err(|e| *e)?;
        Ok(())
    }

    /// Stage the vote, then let the group flusher report it durable, so the
    /// Raft core keeps serving its loop while the disk works. openraft holds
    /// every reply, and does not count this node's own vote, until `callback`
    /// reports `Ok`. The flusher flushes the whole database in submission
    /// order, so the vote reaches disk no later than any log append queued
    /// after it. Every error path still fires `callback`, with `Err`.
    async fn save_vote_flushed(
        &mut self,
        vote: &Vote<u64>,
        callback: VoteFlushed<FerrosRaftConfig>,
    ) -> Result<(), StorageError<u64>> {
        let bytes = match bincode::serialize(vote) {
            Ok(bytes) => bytes,
            Err(e) => {
                callback.vote_io_completed(Err(std::io::Error::other(format!(
                    "vote encode failed: {e}"
                ))));
                return Err(StorageIOError::write_vote(to_any_error(e)).into());
            }
        };
        // Written by the log-IO thread, in order with the appends around it,
        // so the core never waits on sled (forge t_389eb8b4). A failed write
        // reports `Err` to `callback`; a panic drops it, which openraft sees
        // as a failed save, never as success.
        let meta = self.meta.clone();
        let stage: Stage = Box::new(move || {
            meta.insert(META_VOTE, bytes)
                .map(|_previous| ())
                .map_err(|e| format!("vote save failed: {e}"))
        });
        self.flusher
            .submit(FlushRequest {
                db: self.db.clone(),
                stage: Some(Work::Other(stage)),
                needs_flush: true,
                durable: Box::new(move |result| callback.vote_io_completed(result)),
            })
            .await;
        Ok(())
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<u64>>, StorageError<u64>> {
        Ok(Self::load_meta(&self.meta, META_VOTE)?)
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<u64>>,
    ) -> Result<(), StorageError<u64>> {
        // A hint, written without an fsync of its own (W1.19b had one).
        // openraft awaits this call in its core loop before every apply, so
        // a flush here put a full sled flush in front of every commit advance
        // (forge t_deafd7c4). Durability lives in the log append: an entry is
        // reported flushed only once it is on disk. The marker reaches disk
        // with the next append's flush. After a crash it may lag the log or
        // be missing, which is safe: openraft raises the commit index to
        // last_applied and the leader re-commits the rest, and incarnation
        // recovery reads the durable log, not the marker
        // (`CommittedLogReader::committed_entries_from`; test
        // a_stale_or_missing_committed_marker_does_not_block_wal_recovery).
        //
        // Queued for the log-IO thread rather than written here: even a sled
        // insert waits while a batch is waiting for sled's lock behind a
        // flush, and this runs on the core (forge t_389eb8b4). A failed write
        // poisons the store, so the next append reports it to openraft.
        let meta = self.meta.clone();
        let bytes =
            bincode::serialize(&committed).map_err(|e| StorageIOError::write(to_any_error(e)))?;
        *self
            .saved_committed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(committed);
        let stage: Stage = Box::new(move || {
            meta.insert(META_COMMITTED, bytes)
                .map(|_previous| ())
                .map_err(|e| format!("committed marker save failed: {e}"))
        });
        self.flusher
            .submit(FlushRequest {
                db: self.db.clone(),
                stage: Some(Work::Other(stage)),
                needs_flush: false,
                durable: Box::new(|_hint_needs_no_report| {}),
            })
            .await;
        Ok(())
    }

    async fn read_committed(&mut self) -> Result<Option<LogId<u64>>, StorageError<u64>> {
        let saved = *self
            .saved_committed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(committed) = saved {
            return Ok(committed);
        }
        Ok(Self::load_meta::<Option<LogId<u64>>>(&self.meta, META_COMMITTED)?.unwrap_or(None))
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<FerrosRaftConfig>,
    ) -> Result<(), StorageError<u64>>
    where
        I: IntoIterator<Item = Entry<FerrosRaftConfig>> + Send,
        I::IntoIter: Send,
    {
        self.append_reporting(entries, move |result| callback.log_io_completed(result))
            .await
    }

    // openraft's StorageError is third-party; this is the metadata Raft log, not the data path.
    #[allow(clippy::result_large_err)]
    async fn truncate(&mut self, log_id: LogId<u64>) -> Result<(), StorageError<u64>> {
        // Staged entries at or past the point go now; every append queued
        // before this truncate is written before it runs, so its removal on
        // the log-IO thread covers them too. Awaited, because openraft reads
        // the log as truncated once this returns. The wait is for the log-IO
        // thread's turn, which can include one flush in progress: truncation
        // follows a leader change and is rare.
        staged_lock(&self.staged).truncate_from(log_id.index);
        let log = self.log.clone();
        let start = Self::index_key(log_id.index);
        self.flusher
            .run_staged(self.db.clone(), move || {
                // A key that fails to read must fail the truncate: skipping it
                // would leave a conflicting entry in the log.
                let keys_to_remove: Vec<sled::IVec> = log
                    .range(start..)
                    .map(|r| r.map(|(k, _v)| k))
                    .collect::<Result<_, _>>()
                    .map_err(|e| Box::new(StorageIOError::read_logs(to_any_error(e))))?;
                let mut batch = sled::Batch::default();
                for key in keys_to_remove {
                    batch.remove(key);
                }
                log.apply_batch(batch)
                    .map_err(|e| Box::new(StorageIOError::write_logs(to_any_error(e))))
            })
            .await
    }

    // openraft's StorageError is third-party; this is the metadata Raft log, not the data path.
    #[allow(clippy::result_large_err)]
    async fn purge(&mut self, log_id: LogId<u64>) -> Result<(), StorageError<u64>> {
        // A deferred optional purge retains repair material without terminating
        // the Raft worker. Quarantine must not advance its persisted authority.
        let recovery_epoch = self.recovery_admission.epoch();
        if let Err(refusal) = self.recovery_admission.admits_epoch(recovery_epoch) {
            tracing::warn!(%refusal, "deferring Raft log purge during recovery");
            return Ok(());
        }

        // Never delete past what the state machine has durably applied.
        //
        // openraft only asks to purge up to a snapshot it believes exists, so
        // normally this passes the request through untouched. It exists for
        // when that belief and the disk disagree: the snapshot is a separate
        // file with its own durability, so a crash between "snapshot written"
        // and "snapshot durable" leaves this store free to delete entries that
        // survive nowhere else on this node. That is how node3 was stranded on
        // 2026-08-20 -- purged to 3065, applied to 2905, and the entries in
        // between gone for good.
        //
        // Purging less than asked costs disk until the next purge. Purging
        // more than is durable cannot be undone.
        let durable = self
            .durable_applied
            .load(std::sync::atomic::Ordering::Acquire);
        let log_id = match crate::raft::local_state::purge_ceiling(log_id.index, Some(durable)) {
            crate::raft::local_state::PurgeDecision::Purge { .. } => log_id,
            crate::raft::local_state::PurgeDecision::Clamp { through, requested } => {
                tracing::warn!(
                    requested,
                    clamped_to = through,
                    "refusing to purge Raft log past the durably applied index; \
                     the entries above it exist nowhere else on this node. \
                     Purging only what the persisted snapshot covers."
                );
                match self.log_id_at(through) {
                    Ok(Some(id)) => id,
                    Ok(None) => {
                        tracing::warn!(
                            through,
                            "clamped purge point is not present in the log; \
                             skipping this purge"
                        );
                        return Ok(());
                    }
                    Err(e) => {
                        tracing::warn!(
                            %e,
                            through,
                            "could not read the clamped purge point; skipping this purge"
                        );
                        return Ok(());
                    }
                }
            }
            crate::raft::local_state::PurgeDecision::Skip { requested } => {
                tracing::warn!(
                    requested,
                    "refusing to purge Raft log: no snapshot is known to be durable, \
                     so no entry is known to be reconstructable"
                );
                return Ok(());
            }
        };

        // Remove all entries with index <= log_id.index.
        // Big-endian keys: 0x0000..0000 through index_key(log_id.index) inclusive.
        // Run on the log-IO thread, never on the async Raft runtime: under
        // sustained AppendEntries traffic, a synchronous purge of a large
        // segment would stall the lane and miss heartbeat deadlines (W1.20 /
        // I-25), and its `apply_batch` would wait for sled's lock behind any
        // flush in progress (forge t_389eb8b4). Awaited for its outcome, as
        // before; purges follow snapshots and are rare.
        let log = self.log.clone();
        let meta = self.meta.clone();
        let admission = std::sync::Arc::clone(&self.recovery_admission);
        let tail = self.staged.clone();
        let end_inclusive = Self::index_key(log_id.index);
        self.flusher
            .run_staged(self.db.clone(), move || -> Result<(), Box<StorageIOError<u64>>> {
                let mut io_result = None;
                let publication = admission.with_admission_epoch(recovery_epoch, || {
                    io_result = Some((|| {
                        // The authority update belongs to the same admitted job as
                        // deletion, not the caller that may only have queued it.
                        Self::save_meta(&meta, META_LAST_PURGED, &log_id).map_err(Box::new)?;
                        // A key that fails to read must fail the purge rather
                        // than survive below the published last_purged.
                        let keys_to_remove: Vec<sled::IVec> = log
                            .range(..=end_inclusive)
                            .map(|r| r.map(|(k, _v)| k))
                            .collect::<Result<_, _>>()
                            .map_err(|e| Box::new(StorageIOError::read_logs(to_any_error(e))))?;

                        let mut batch = sled::Batch::default();
                        for key in keys_to_remove {
                            batch.remove(key);
                        }
                        log.apply_batch(batch)
                            .map_err(|e| Box::new(StorageIOError::write_logs(to_any_error(e))))?;
                        // Only now: a purge refused above keeps the tail too.
                        staged_lock(&tail).purge_through(log_id.index);
                        Ok(())
                    })());
                });
                // Detection can overlap already-admitted I/O. Its actual result
                // must survive a post-publication epoch refusal, especially Err.
                if let Some(result) = io_result {
                    return result;
                }
                if let Err(refusal) = publication {
                    tracing::warn!(%refusal, "deferring Raft log purge at publication boundary");
                }
                Ok(())
            })
            .await
    }
}

// ---------------------------------------------------------------------------
// Utility
// ---------------------------------------------------------------------------

/// Convert an error into an `AnyError` for openraft storage errors.
fn to_any_error(e: impl std::error::Error + Send + Sync + 'static) -> AnyError {
    AnyError::new(&e)
}

/// Lowercase hex of the first `max` bytes of `bytes`.
fn hex_preview(bytes: &[u8], max: usize) -> String {
    crate::hex::lower_prefix(bytes, max)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    // test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
    #![allow(clippy::result_large_err)]
    use super::*;

    use openraft::storage::RaftLogStorage;
    use openraft::{CommittedLeaderId, EntryPayload};

    /// The hex preview in an `UndecodableEntry` report is what an operator
    /// reads to identify a damaged log tail: lowercase, two digits per byte,
    /// bounded by `max` (T6 replaced the per-byte `format!`).
    #[test]
    fn hex_preview_is_lowercase_zero_padded_and_bounded() {
        assert_eq!(hex_preview(&[], 16), "");
        assert_eq!(hex_preview(&[0x00], 16), "00");
        assert_eq!(hex_preview(&[0x09], 16), "09");
        assert_eq!(hex_preview(&[0xff], 16), "ff");
        let key: Vec<u8> = (0u8..32).collect();
        assert_eq!(
            hex_preview(&key, 32),
            "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
        );
        assert_eq!(hex_preview(&key, 16), "000102030405060708090a0b0c0d0e0f");
        assert_eq!(hex_preview(&key, 0), "");
        assert_eq!(hex_preview(&key, 99), hex_preview(&key, 32));
    }

    /// Differential oracle: `take(max).map(|b| format!("{b:02x}"))`, the
    /// expression `hex_preview` used to be.
    #[test]
    fn hex_preview_matches_the_old_expression() {
        let bytes: Vec<u8> = (0..=255u8).cycle().take(40).collect();
        for max in 0..=bytes.len() + 2 {
            let expected: String = bytes.iter().take(max).map(|b| format!("{b:02x}")).collect();
            assert_eq!(hex_preview(&bytes, max), expected, "max={max}");
        }
    }

    /// Helper: create a blank entry at the given index.
    fn blank_entry(term: u64, index: u64) -> Entry<FerrosRaftConfig> {
        Entry {
            log_id: LogId::new(CommittedLeaderId::new(term, 0), index),
            payload: EntryPayload::Blank,
        }
    }

    fn normal_entry(term: u64, index: u64, op: RaftOp) -> Entry<FerrosRaftConfig> {
        Entry {
            log_id: LogId::new(CommittedLeaderId::new(term, 0), index),
            payload: EntryPayload::Normal(RaftCommand {
                op,
                schema_version: Uuid::new_v4(),
            }),
        }
    }

    // -- append durability across a crash ----------------------------------

    /// Set in the child process of
    /// [`an_entry_reported_durable_survives_a_kill_right_after_the_report`]:
    /// the raft directory it appends into.
    const CRASH_CHILD_DIR: &str = "FERROSA_LOG_STORE_CRASH_CHILD_DIR";
    const CRASH_ENTRIES: u64 = 8;

    /// Child half: append, wait for the durability report, announce it on
    /// stdout, then park until the parent SIGKILLs this process. Nothing
    /// after the report runs, so no drop-time flush can rescue the entries.
    fn crash_child_appends_then_parks(dir: &str) -> ! {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("child runtime");
        runtime.block_on(async {
            let mut store = SledLogStore::new(Path::new(dir)).expect("child opens the store");
            let (tx, rx) = tokio::sync::oneshot::channel();
            let entries: Vec<_> = (1..=CRASH_ENTRIES).map(|i| blank_entry(1, i)).collect();
            store
                .append_reporting(entries, move |result| {
                    tx.send(result).expect("the child awaits the report");
                })
                .await
                .expect("child append");
            rx.await
                .expect("append_reporting always reports")
                .expect("the append is reported durable");
            use std::io::Write as _;
            let mut out = std::io::stdout().lock();
            writeln!(out, "REPORTED-DURABLE").expect("child stdout");
            out.flush().expect("child stdout flush");
            std::thread::sleep(Duration::from_secs(120));
            panic!("the parent never killed the crash child");
        })
    }

    /// Raft safety: once `append` reports `LogFlushed(Ok)`, a follower acks
    /// the entries and a leader counts itself toward their quorum. An entry
    /// reported durable and then lost in a crash can therefore un-commit a
    /// committed write. Kill the process the instant the report arrives,
    /// reopen, and require every reported entry.
    #[test]
    fn an_entry_reported_durable_survives_a_kill_right_after_the_report() {
        if let Ok(dir) = std::env::var(CRASH_CHILD_DIR) {
            crash_child_appends_then_parks(&dir);
        }
        use std::io::BufRead as _;
        let dir = tempfile::tempdir().unwrap();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "raft::log_store::tests::an_entry_reported_durable_survives_a_kill_right_after_the_report",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(CRASH_CHILD_DIR, dir.path())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("spawn the crash child");
        let stdout = child.stdout.take().expect("child stdout is piped");
        let reported = std::io::BufReader::new(stdout)
            .lines()
            .take(10_000)
            .map(|line| line.expect("read child stdout"))
            // libtest prints "test <name> ... " without a newline before the test
            // runs, so the marker may share that line.
            .any(|line| line.ends_with("REPORTED-DURABLE"));
        // SIGKILL, before the child's own threads (sled's periodic flusher
        // among them) get a chance to write anything more.
        child.kill().expect("kill the crash child");
        let status = child.wait().expect("reap the crash child");
        assert!(
            reported,
            "the child exited without reporting durability: {status}"
        );

        let store = SledLogStore::new(dir.path()).expect("reopen after the crash");
        let present: Vec<u64> = (1..=CRASH_ENTRIES)
            .filter(|i| {
                store
                    .log
                    .get(SledLogStore::index_key(*i))
                    .expect("read the reopened log")
                    .is_some()
            })
            .collect();
        assert_eq!(
            present.len() as u64,
            CRASH_ENTRIES,
            "entries reported durable were lost when the process died right after the report; \
             survived: {present:?} of 1..={CRASH_ENTRIES}"
        );
    }

    // -- the Raft core never waits on a flush -------------------------------

    /// openraft awaits `append` on its core loop, and its contract is that
    /// `append` returns once the entries are saved in memory. While a sled
    /// flush holds the disk (a slow fsync), `append` must still return at once,
    /// with the entries readable, and report durability only once the flush is
    /// done. RED before the fix: `append` waited for `Tree::apply_batch`, which
    /// waits for sled's flush lock, so the core stalled for the whole fsync and
    /// answered no heartbeat, vote or leadership check meanwhile.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial(sled_global_lock)]
    async fn an_append_returns_while_a_sled_flush_holds_the_disk() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SledLogStore::new(dir.path()).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let stall = SledFlushStall::begin();
        let returned = tokio::time::timeout(
            Duration::from_millis(250),
            store.append_reporting(vec![blank_entry(1, 1), blank_entry(1, 2)], move |result| {
                let _receiver_waits = tx.send(result.is_ok());
            }),
        )
        .await;
        let reported_during_stall = rx.try_recv().is_ok();
        let read_during_stall = if returned.is_ok() {
            let mut reader = store.get_log_reader().await;
            tokio::time::timeout(Duration::from_millis(250), reader.try_get_log_entries(1..3))
                .await
                .ok()
        } else {
            None
        };
        drop(stall);
        assert!(
            returned.is_ok(),
            "append did not return within 250 ms while a sled flush held the disk: \
             the Raft core waits for the fsync"
        );
        returned.unwrap().expect("append");
        assert!(
            !reported_during_stall,
            "durability was reported while the flush was still stalled"
        );
        let read_during_stall = read_during_stall
            .expect("a read of the just-appended entries did not return within 250 ms")
            .expect("read the just-appended entries");
        assert_eq!(
            read_during_stall
                .iter()
                .map(|e| e.log_id.index)
                .collect::<Vec<_>>(),
            vec![1, 2],
            "entries must be readable as soon as append returns"
        );
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(10)),
            Ok(true),
            "the append must be reported durable once the flush completes"
        );
        let after = store.try_get_log_entries(1..3).await.unwrap();
        assert_eq!(
            after.iter().map(|e| e.log_id.index).collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(
            store
                .get_log_state()
                .await
                .unwrap()
                .last_log_id
                .map(|id| id.index),
            Some(2)
        );
    }

    /// Appends that queue behind one another reach sled as ONE batch per
    /// group, not one `apply_batch` per append: each `apply_batch` takes
    /// sled's process-wide write lock, which waits out any flush in the
    /// process, so N appends cost N such waits (t_ee490f6c). Counted on the
    /// store, not timed. RED before the fix: 8 appends in 2 groups took 8
    /// batches.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial(sled_global_lock)]
    async fn appends_queued_together_reach_sled_as_one_batch_per_group() {
        const APPENDS: u64 = 8;
        let dir = tempfile::tempdir().unwrap();
        let mut store = SledLogStore::new(dir.path()).unwrap();
        let stats = std::sync::Arc::clone(&store.flusher.stats);
        let (tx, rx) = std::sync::mpsc::channel();
        // The first append's write waits on the stall; the rest queue behind it.
        let stall = SledFlushStall::begin();
        for index in 1..=APPENDS {
            let tx = tx.clone();
            store
                .append_reporting(vec![blank_entry(1, index)], move |result| {
                    let _receiver_waits = tx.send(result.is_ok());
                })
                .await
                .expect("append");
        }
        drop(stall);
        for index in 1..=APPENDS {
            assert_eq!(
                rx.recv_timeout(Duration::from_secs(10)),
                Ok(true),
                "append {index} was not reported durable"
            );
        }
        let read = |counter: &std::sync::atomic::AtomicU64| {
            counter.load(std::sync::atomic::Ordering::Relaxed)
        };
        let (appends, groups, batches) = (
            read(&stats.appends),
            read(&stats.append_groups),
            read(&stats.log_batches),
        );
        assert_eq!(appends, APPENDS, "every append passes the log-IO thread");
        assert!(
            groups < appends,
            "precondition: appends must have queued together ({appends} appends in {groups} groups)"
        );
        assert_eq!(
            batches, groups,
            "{appends} appends in {groups} groups took {batches} sled batches: one per append, \
             so each paid sled's process-wide write lock"
        );
        let entries = store.try_get_log_entries(1..APPENDS + 1).await.unwrap();
        assert_eq!(entries.len() as u64, APPENDS);
    }

    /// The in-memory tail keeps at most `LogTail::RETAINED` entries sled
    /// already holds, and reads spanning the evicted part and the tail return
    /// the whole range from both. A guard written with the tail, not a red.
    #[tokio::test]
    async fn the_log_tail_stays_bounded_and_reads_span_it_and_sled() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SledLogStore::new(dir.path()).unwrap();
        let total = LogTail::RETAINED as u64 + 300;
        // Batches of 100, so eviction runs across many batches.
        let (tx, rx) = std::sync::mpsc::channel();
        let starts: Vec<u64> = (1..=total).step_by(100).collect();
        for &start in &starts {
            let tx = tx.clone();
            let batch: Vec<_> = (start..=(start + 99).min(total))
                .map(|index| blank_entry(1, index))
                .collect();
            store
                .append_reporting(batch, move |result| {
                    let _receiver_waits = tx.send(result.is_ok());
                })
                .await
                .expect("append");
        }
        // Not a latency bound: the disk is shared with whatever else runs.
        for _ in &starts {
            assert_eq!(rx.recv_timeout(Duration::from_secs(60)), Ok(true));
        }
        // Each batch evicts once sled holds it; the last report follows the
        // last batch, so every eviction has run.
        let kept = staged_lock(&store.staged).entries.len();
        assert!(
            kept <= LogTail::RETAINED,
            "the tail kept {kept} entries, more than {}",
            LogTail::RETAINED
        );
        let all = store.try_get_log_entries(1..=total).await.unwrap();
        assert_eq!(
            all.iter().map(|e| e.log_id.index).collect::<Vec<_>>(),
            (1..=total).collect::<Vec<_>>()
        );
        assert_eq!(
            store
                .get_log_state()
                .await
                .unwrap()
                .last_log_id
                .map(|id| id.index),
            Some(total)
        );
    }

    // -- append_and_read_back ---------------------------------------------

    #[tokio::test]
    async fn append_and_read_back() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SledLogStore::new(dir.path()).unwrap();

        let entries = vec![blank_entry(1, 1), blank_entry(1, 2), blank_entry(1, 3)];

        // We can't construct a real LogFlushed (its constructor is pub(crate)
        // inside openraft), so we use the RaftLogReader trait directly and
        // insert via the sled batch path that `append` uses internally.
        {
            let mut batch = sled::Batch::default();
            for entry in &entries {
                let key = SledLogStore::index_key(entry.log_id.index);
                let val = SledLogStore::serialize_entry(entry).unwrap();
                batch.insert(&key, val);
            }
            store.log.apply_batch(batch).unwrap();
        }

        let read_back: Vec<Entry<FerrosRaftConfig>> =
            store.try_get_log_entries(1u64..4u64).await.unwrap();

        assert_eq!(read_back.len(), 3);
        for (i, entry) in read_back.iter().enumerate() {
            assert_eq!(entry.log_id.index, (i as u64) + 1);
        }
    }

    // -- purge_removes_old_entries ----------------------------------------

    /// The guard has to hold through the real `purge`, not only in the pure
    /// decision function -- an inert guard reads exactly like a working one.
    ///
    /// Entries 1..=5 exist and the snapshot covers 3. openraft asks to purge
    /// through 5. Deleting 4 and 5 would remove this node's only copy of them,
    /// which is what stranded node3 on 2026-08-20, so the purge must stop at 3.
    #[tokio::test]
    async fn quarantined_purge_defers_without_deleting_repair_logs() {
        use openraft::storage::RaftLogStorage;
        let dir = tempfile::tempdir().unwrap();
        let mut store = SledLogStore::new(dir.path()).unwrap();
        let admission = std::sync::Arc::new(super::super::quarantine::RecoveryAdmission::new());
        store.set_recovery_admission(std::sync::Arc::clone(&admission));
        store
            .append_inner(vec![
                blank_entry(1, 1),
                blank_entry(1, 2),
                blank_entry(1, 3),
            ])
            .await
            .unwrap();
        store.db.flush().unwrap();
        store
            .durable_applied
            .store(3, std::sync::atomic::Ordering::Release);
        assert_eq!(store.try_get_log_entries(1..4).await.unwrap().len(), 3);
        let mut reader = store.get_log_reader().await;
        assert!(std::sync::Arc::ptr_eq(
            &reader.recovery_admission,
            &admission
        ));
        admission.quarantine(
            "owned-raft-group",
            "repair still needs retained log material",
        );
        assert!(
            reader
                .purge(LogId::new(CommittedLeaderId::new(1, 0), 3))
                .await
                .is_ok(),
            "an optional deferred purge must not fatally close the repair Core"
        );
        assert_eq!(store.last_purged_log_id().unwrap(), None);
        assert_eq!(store.try_get_log_entries(1..4).await.unwrap().len(), 3);
        drop(reader);
        drop(store);
        let mut reopened = SledLogStore::new(dir.path()).unwrap();
        assert_eq!(reopened.last_purged_log_id().unwrap(), None);
        assert_eq!(
            reopened.try_get_log_entries(1..4).await.unwrap().len(),
            3,
            "a deferred purge must retain committed repair material after cold reopen"
        );
    }

    #[tokio::test]
    async fn busy_publication_defers_purge_without_mutating_disk_authority() {
        use openraft::storage::RaftLogStorage;
        let dir = tempfile::tempdir().unwrap();
        let mut store = SledLogStore::new(dir.path()).unwrap();
        let admission = std::sync::Arc::new(super::super::quarantine::RecoveryAdmission::new());
        store.set_recovery_admission(std::sync::Arc::clone(&admission));
        store
            .append_inner(vec![
                blank_entry(1, 1),
                blank_entry(1, 2),
                blank_entry(1, 3),
            ])
            .await
            .unwrap();
        store.db.flush().unwrap();
        store
            .durable_applied
            .store(3, std::sync::atomic::Ordering::Release);
        let epoch = admission.epoch();
        let held = std::sync::Arc::clone(&admission);
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let publisher = std::thread::spawn(move || {
            held.with_admission_epoch(epoch, || {
                ready_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            })
            .unwrap();
        });
        ready_rx.await.unwrap();
        let result = store
            .purge(LogId::new(CommittedLeaderId::new(1, 0), 3))
            .await;
        let point = store.last_purged_log_id().unwrap();
        let entries = store.try_get_log_entries(1..4).await.unwrap();
        release_tx.send(()).unwrap();
        publisher.join().unwrap();
        assert!(
            result.is_ok(),
            "busy optional purge must defer, not kill the Core"
        );
        assert_eq!(
            point, None,
            "publication contention must not advance purge authority"
        );
        assert_eq!(entries.len(), 3);
        drop(store);
        let mut reopened = SledLogStore::new(dir.path()).unwrap();
        assert_eq!(reopened.last_purged_log_id().unwrap(), None);
        assert_eq!(reopened.try_get_log_entries(1..4).await.unwrap().len(), 3);
    }

    #[tokio::test]
    async fn purge_stops_at_the_durably_applied_index() {
        use openraft::storage::RaftLogStorage;

        let dir = tempfile::tempdir().unwrap();
        let mut store = SledLogStore::new(dir.path()).unwrap();

        {
            let mut batch = sled::Batch::default();
            for idx in 1u64..=5 {
                let entry = blank_entry(1, idx);
                batch.insert(
                    &SledLogStore::index_key(idx),
                    SledLogStore::serialize_entry(&entry).unwrap(),
                );
            }
            store.log.apply_batch(batch).unwrap();
        }

        // The snapshot on disk only covers index 3.
        store
            .durable_applied
            .store(3, std::sync::atomic::Ordering::Release);

        store
            .purge(LogId::new(CommittedLeaderId::new(1, 0), 5))
            .await
            .unwrap();

        let remaining = store.try_get_log_entries(1u64..6u64).await.unwrap();
        let indexes: Vec<u64> = remaining.iter().map(|e| e.log_id.index).collect();
        assert_eq!(
            indexes,
            vec![4, 5],
            "entries above the durable snapshot must survive the purge"
        );

        let state = <SledLogStore as RaftLogStorage<FerrosRaftConfig>>::get_log_state(&mut store)
            .await
            .unwrap();
        assert_eq!(
            state.last_purged_log_id.map(|id| id.index),
            Some(3),
            "the recorded purge point must match what was actually deleted, or \
             the node restarts believing entries are gone that are not"
        );

        assert_eq!(
            crate::raft::local_state::classify_local_raft_state(Some(3), Some(3), None),
            crate::raft::local_state::LocalRaftState::Usable
        );
    }

    #[tokio::test]
    async fn purge_removes_old_entries() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SledLogStore::new(dir.path()).unwrap();

        // Insert entries 1..=5 directly.
        {
            let mut batch = sled::Batch::default();
            for idx in 1u64..=5 {
                let entry = blank_entry(1, idx);
                let key = SledLogStore::index_key(idx);
                let val = SledLogStore::serialize_entry(&entry).unwrap();
                batch.insert(&key, val);
            }
            store.log.apply_batch(batch).unwrap();
        }

        // A purge may not run past what the state machine has durably applied,
        // so say that a snapshot covering these entries exists. Without this
        // the store correctly refuses to delete anything -- deleting entries
        // no snapshot covers is what strands a node.
        store
            .durable_applied
            .store(5, std::sync::atomic::Ordering::Release);

        // Purge up to index 3 (inclusive).
        let purge_id = LogId::new(CommittedLeaderId::new(1, 0), 3);
        store.purge(purge_id).await.unwrap();

        // Entries 1-3 should be gone.
        let remaining = store.try_get_log_entries(1u64..6u64).await.unwrap();
        assert_eq!(remaining.len(), 2);
        assert_eq!(remaining[0].log_id.index, 4);
        assert_eq!(remaining[1].log_id.index, 5);

        // last_purged should be recorded.
        let state =
            <SledLogStore as openraft::storage::RaftLogStorage<FerrosRaftConfig>>::get_log_state(
                &mut store,
            )
            .await
            .unwrap();
        assert_eq!(state.last_purged_log_id, Some(purge_id));
    }

    // -- vote_persistence -------------------------------------------------

    #[tokio::test]
    async fn vote_persistence() {
        let dir = tempfile::tempdir().unwrap();

        let vote = Vote::new(5, 42);

        // Save via first store instance.
        {
            let mut store = SledLogStore::new(dir.path()).unwrap();
            <SledLogStore as openraft::storage::RaftLogStorage<FerrosRaftConfig>>::save_vote(
                &mut store, &vote,
            )
            .await
            .unwrap();
        }

        // Re-open and read back.
        {
            let mut store = SledLogStore::new(dir.path()).unwrap();
            let read_back =
                <SledLogStore as openraft::storage::RaftLogStorage<FerrosRaftConfig>>::read_vote(
                    &mut store,
                )
                .await
                .unwrap();
            assert_eq!(read_back, Some(vote));
        }
    }

    // -- empty_store_state ------------------------------------------------

    #[tokio::test]
    async fn empty_store_state() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SledLogStore::new(dir.path()).unwrap();

        let state =
            <SledLogStore as openraft::storage::RaftLogStorage<FerrosRaftConfig>>::get_log_state(
                &mut store,
            )
            .await
            .unwrap();
        assert_eq!(state.last_purged_log_id, None);
        assert_eq!(state.last_log_id, None);

        let vote =
            <SledLogStore as openraft::storage::RaftLogStorage<FerrosRaftConfig>>::read_vote(
                &mut store,
            )
            .await
            .unwrap();
        assert_eq!(vote, None);
    }

    // -- get_log_state with entries present --------------------------------

    #[tokio::test]
    async fn get_log_state_returns_last_entry() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SledLogStore::new(dir.path()).unwrap();

        // Insert entries 1..=3 directly.
        {
            let mut batch = sled::Batch::default();
            for idx in 1u64..=3 {
                let entry = blank_entry(2, idx);
                let key = SledLogStore::index_key(idx);
                let val = SledLogStore::serialize_entry(&entry).unwrap();
                batch.insert(&key, val);
            }
            store.log.apply_batch(batch).unwrap();
        }

        let state =
            <SledLogStore as openraft::storage::RaftLogStorage<FerrosRaftConfig>>::get_log_state(
                &mut store,
            )
            .await
            .unwrap();
        assert_eq!(state.last_purged_log_id, None);
        assert!(state.last_log_id.is_some());
        assert_eq!(state.last_log_id.unwrap().index, 3);
    }

    /// W1.19c — round-trip an entry through the new
    /// magic-prefix framing.  The bytes must start with `FRE1` + the
    /// version tag, and decode back into the same entry.
    #[test]
    fn entry_with_magic_prefix_roundtrips() {
        let entry = normal_entry(
            3,
            7,
            RaftOp::LeaveNode {
                node_id: 0xDEAD_BEEFu64,
            },
        );
        let bytes = SledLogStore::serialize_entry(&entry).unwrap();
        assert_eq!(
            &bytes[..4],
            &SledLogStore::ENTRY_MAGIC,
            "tagged entry must start with the magic prefix",
        );
        assert_eq!(
            bytes[4],
            crate::raft::entry_frame::FORMAT_PRE_CHAR_WIDTH,
            "fifth byte is the format tag; an entry with no char(n) column keeps \
             v0.41.4's layout, so it is format 1",
        );
        let decoded = SledLogStore::deserialize_entry(&bytes).unwrap();
        match decoded.payload {
            EntryPayload::Normal(RaftCommand {
                op: RaftOp::LeaveNode { node_id },
                ..
            }) => assert_eq!(node_id, 0xDEAD_BEEFu64),
            other => panic!("unexpected payload: {other:?}"),
        }
    }

    /// W1.19c — legacy entries (no magic prefix) still decode.
    /// Asserts the back-compat fallthrough remains in place.
    #[test]
    fn legacy_log_decode_unambiguous() {
        // Hand-craft a bare bincoded Entry — legacy on-disk form.
        let entry = normal_entry(
            5,
            11,
            RaftOp::AssignTokens {
                node_id: 42,
                tokens: vec![100, 200, 300],
            },
        );
        let bare = bincode::serialize(&entry).unwrap();
        // Untagged decode goes through the legacy fallthrough.
        let decoded = SledLogStore::deserialize_entry(&bare).unwrap();
        match decoded.payload {
            EntryPayload::Normal(RaftCommand {
                op: RaftOp::AssignTokens { node_id, tokens },
                ..
            }) => {
                assert_eq!(node_id, 42);
                assert_eq!(tokens, vec![100, 200, 300]);
            }
            other => panic!("unexpected payload: {other:?}"),
        }
    }

    /// W1.19c — an unknown future format version is rejected loudly
    /// instead of being silently reinterpreted as legacy data.
    #[test]
    fn entry_with_unknown_version_fails_loud() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&SledLogStore::ENTRY_MAGIC);
        bytes.push(0xFF); // version we do not understand
        bytes.extend_from_slice(&[0u8; 64]);
        let err = SledLogStore::deserialize_entry(&bytes).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("unsupported entry format version"),
            "expected unknown-version error, got: {msg}",
        );
    }

    #[test]
    fn deserialize_entry_reads_pre_update_node_info_log_format() {
        let schema_version = Uuid::new_v4();
        let legacy_entry = openraft::Entry::<LegacyFerrosRaftConfigPreUpdateNodeInfo> {
            log_id: LogId::new(CommittedLeaderId::new(7, 3), 42),
            payload: EntryPayload::Normal(LegacyRaftCommandPreUpdateNodeInfo {
                op: LegacyRaftOpPreUpdateNodeInfo::LeaveNode { node_id: 9 },
                schema_version,
            }),
        };

        let encoded = bincode::serialize(&legacy_entry).unwrap();
        let decoded = SledLogStore::deserialize_entry(&encoded).unwrap();

        match decoded.payload {
            EntryPayload::Normal(RaftCommand {
                op: RaftOp::LeaveNode { node_id },
                schema_version: decoded_version,
            }) => {
                assert_eq!(node_id, 9);
                assert_eq!(decoded_version, schema_version);
            }
            other => panic!("expected legacy LeaveNode to decode, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn recover_topology_state_replays_topology_commands_from_log() {
        let dir = tempfile::tempdir().unwrap();
        let store = SledLogStore::new(dir.path()).unwrap();
        let node1 = Uuid::from_u128(1);
        let node2 = Uuid::from_u128(2);
        let node1_id = super::super::uuid_to_node_id(node1);
        let node2_id = super::super::uuid_to_node_id(node2);

        let mut batch = sled::Batch::default();
        for entry in [
            normal_entry(
                1,
                1,
                RaftOp::JoinNode(NodeInfo {
                    host_id: node1,
                    addr: "10.0.0.1:7000".to_string(),
                    data_center: "dc1".to_string(),
                    rack: "rack1".to_string(),
                    state: NodeState::Joining,
                    cql_broadcast: Some("127.0.0.1:19042".to_string()),
                }),
            ),
            normal_entry(
                1,
                2,
                RaftOp::JoinNode(NodeInfo {
                    host_id: node2,
                    addr: "10.0.0.2:7000".to_string(),
                    data_center: "dc1".to_string(),
                    rack: "rack1".to_string(),
                    state: NodeState::Joining,
                    cql_broadcast: Some("127.0.0.1:19043".to_string()),
                }),
            ),
            normal_entry(
                1,
                3,
                RaftOp::AssignTokens {
                    node_id: node1_id,
                    tokens: vec![-10, 10],
                },
            ),
            normal_entry(
                1,
                4,
                RaftOp::AssignTokens {
                    node_id: node2_id,
                    tokens: vec![20, 30],
                },
            ),
            normal_entry(
                1,
                5,
                RaftOp::SetNodeState {
                    node_id: node1_id,
                    state: NodeState::Normal,
                },
            ),
            normal_entry(
                1,
                6,
                RaftOp::UpdateNodeInfo(NodeInfo {
                    host_id: node2,
                    addr: "10.0.0.22:7000".to_string(),
                    data_center: "dc1".to_string(),
                    rack: "rack2".to_string(),
                    state: NodeState::Normal,
                    cql_broadcast: Some("127.0.0.1:29043".to_string()),
                }),
            ),
            normal_entry(1, 7, RaftOp::LeaveNode { node_id: node1_id }),
        ] {
            let key = SledLogStore::index_key(entry.log_id.index);
            let val = SledLogStore::serialize_entry(&entry).unwrap();
            batch.insert(&key, val);
        }
        store.log.apply_batch(batch).unwrap();

        let topology = store.recover_topology_state().unwrap();

        assert_eq!(topology.members.len(), 1);
        let node2_info = topology.members.get(&node2_id).unwrap();
        assert_eq!(node2_info.addr, "10.0.0.22:7000");
        assert_eq!(node2_info.rack, "rack2");
        assert_eq!(node2_info.cql_broadcast.as_deref(), Some("127.0.0.1:29043"));
        assert_eq!(node2_info.state, NodeState::Normal);
        assert_eq!(topology.token_map.len(), 2);
        assert_eq!(topology.token_map.get(&20), Some(&node2_id));
        assert_eq!(topology.token_map.get(&30), Some(&node2_id));
        assert!(!topology.token_map.values().any(|owner| *owner == node1_id));
    }

    // -- save_committed / read_committed round-trip -----------------------

    #[tokio::test]
    async fn committed_persistence() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SledLogStore::new(dir.path()).unwrap();

        // Initially no committed value.
        let initial =
            <SledLogStore as openraft::storage::RaftLogStorage<FerrosRaftConfig>>::read_committed(
                &mut store,
            )
            .await
            .unwrap();
        assert_eq!(initial, None);

        // Save a committed log id.
        let committed = Some(LogId::new(CommittedLeaderId::new(3, 0), 7));
        <SledLogStore as openraft::storage::RaftLogStorage<FerrosRaftConfig>>::save_committed(
            &mut store, committed,
        )
        .await
        .unwrap();

        // Read back.
        let read_back =
            <SledLogStore as openraft::storage::RaftLogStorage<FerrosRaftConfig>>::read_committed(
                &mut store,
            )
            .await
            .unwrap();
        assert_eq!(read_back, committed);
    }

    // -- truncate removes entries from given index onward ------------------

    #[tokio::test]
    async fn truncate_removes_tail_entries() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SledLogStore::new(dir.path()).unwrap();

        // Insert entries 1..=5.
        {
            let mut batch = sled::Batch::default();
            for idx in 1u64..=5 {
                let entry = blank_entry(1, idx);
                let key = SledLogStore::index_key(idx);
                let val = SledLogStore::serialize_entry(&entry).unwrap();
                batch.insert(&key, val);
            }
            store.log.apply_batch(batch).unwrap();
        }

        // Truncate from index 3 onward (3, 4, 5 removed).
        let truncate_id = LogId::new(CommittedLeaderId::new(1, 0), 3);
        <SledLogStore as openraft::storage::RaftLogStorage<FerrosRaftConfig>>::truncate(
            &mut store,
            truncate_id,
        )
        .await
        .unwrap();

        // Only entries 1 and 2 should remain.
        let remaining = store.try_get_log_entries(1u64..6u64).await.unwrap();
        assert_eq!(remaining.len(), 2);
        assert_eq!(remaining[0].log_id.index, 1);
        assert_eq!(remaining[1].log_id.index, 2);
    }

    // -- get_log_reader returns independent reader -------------------------

    #[tokio::test]
    async fn get_log_reader_returns_reader_with_same_data() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SledLogStore::new(dir.path()).unwrap();

        // Insert an entry
        {
            let mut batch = sled::Batch::default();
            let entry = blank_entry(1, 1);
            let key = SledLogStore::index_key(1);
            let val = SledLogStore::serialize_entry(&entry).unwrap();
            batch.insert(&key, val);
            store.log.apply_batch(batch).unwrap();
        }

        let mut reader =
            <SledLogStore as openraft::storage::RaftLogStorage<FerrosRaftConfig>>::get_log_reader(
                &mut store,
            )
            .await;

        let entries = reader.try_get_log_entries(1u64..2u64).await.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].log_id.index, 1);
    }

    // -- range queries with various bounds --------------------------------

    #[tokio::test]
    async fn try_get_log_entries_empty_range() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SledLogStore::new(dir.path()).unwrap();

        // Insert entries 1..=3
        {
            let mut batch = sled::Batch::default();
            for idx in 1u64..=3 {
                let entry = blank_entry(1, idx);
                let key = SledLogStore::index_key(idx);
                let val = SledLogStore::serialize_entry(&entry).unwrap();
                batch.insert(&key, val);
            }
            store.log.apply_batch(batch).unwrap();
        }

        // Range that doesn't match any entries
        let entries = store.try_get_log_entries(10u64..20u64).await.unwrap();
        assert!(entries.is_empty());
    }

    /// Regression for the live `raft_core.rs:769` panic: openraft asked for a
    /// reversed apply window, the store returned an empty `Vec`, and openraft
    /// indexed `entries[len - 1]` (`usize::MAX`). The storage boundary must
    /// reject a reversed range loudly while preserving ordinary empty ranges.
    #[tokio::test]
    #[allow(clippy::reversed_empty_ranges)] // The invalid range is the regression input.
    async fn try_get_log_entries_reversed_range_fails_loud() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SledLogStore::new(dir.path()).unwrap();

        let err = store
            .try_get_log_entries(9u64..4u64)
            .await
            .expect_err("a reversed apply range must never look like a valid empty read");

        let rendered = err.to_string();
        assert!(rendered.contains("reversed Raft log range"), "{rendered}");
        assert!(rendered.contains("start=9"), "{rendered}");
        assert!(rendered.contains("end=4"), "{rendered}");
    }

    #[tokio::test]
    async fn try_get_log_entries_single_entry() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SledLogStore::new(dir.path()).unwrap();

        {
            let mut batch = sled::Batch::default();
            for idx in 1u64..=5 {
                let entry = blank_entry(1, idx);
                let key = SledLogStore::index_key(idx);
                let val = SledLogStore::serialize_entry(&entry).unwrap();
                batch.insert(&key, val);
            }
            store.log.apply_batch(batch).unwrap();
        }

        // Get exactly one entry
        let entries = store.try_get_log_entries(3u64..4u64).await.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].log_id.index, 3);
    }

    // -- reset ------------------------------------------------------------

    #[tokio::test]
    async fn reset_replaces_log_and_meta_with_empty_store() {
        let dir = tempfile::tempdir().unwrap();

        // Pre-populate: 3 log entries + a vote + a committed marker.
        {
            let mut store = SledLogStore::new(dir.path()).unwrap();
            let mut batch = sled::Batch::default();
            for idx in 1u64..=3 {
                let entry = blank_entry(7, idx);
                let key = SledLogStore::index_key(idx);
                let val = SledLogStore::serialize_entry(&entry).unwrap();
                batch.insert(&key, val);
            }
            store.log.apply_batch(batch).unwrap();

            let vote = Vote::new(7, 99);
            <SledLogStore as openraft::storage::RaftLogStorage<FerrosRaftConfig>>::save_vote(
                &mut store, &vote,
            )
            .await
            .unwrap();

            let committed = Some(LogId::new(CommittedLeaderId::new(7, 0), 3));
            <SledLogStore as openraft::storage::RaftLogStorage<FerrosRaftConfig>>::save_committed(
                &mut store, committed,
            )
            .await
            .unwrap();

            store.db.flush().unwrap();
        } // drop releases sled lock

        let counts = SledLogStore::reset(dir.path()).expect("reset must succeed on a free dir");
        assert_eq!(counts.log_entries, None);
        assert_eq!(counts.meta_keys, None);
        assert!(
            counts.backup_path.as_ref().is_some_and(|p| p.exists()),
            "reset must retain the previous raft dir as a backup"
        );

        // Reopen and confirm trees are empty.
        let mut store = SledLogStore::new(dir.path()).unwrap();
        let remaining = store.try_get_log_entries(0u64..100u64).await.unwrap();
        assert!(remaining.is_empty(), "log tree must be empty after reset");
        let vote_after =
            <SledLogStore as openraft::storage::RaftLogStorage<FerrosRaftConfig>>::read_vote(
                &mut store,
            )
            .await
            .unwrap();
        assert!(vote_after.is_none(), "vote must be cleared after reset");
    }

    #[test]
    fn reset_replaces_raft_dir_and_leaves_fresh_dir_immediately_openable() {
        let dir = tempfile::tempdir().unwrap();
        let original_path = dir.path().to_path_buf();
        let marker = original_path.join("operator-note.txt");
        std::fs::write(&marker, b"kept with reset backup").unwrap();

        {
            let db = SledLogStore::open_sled_db_with_lock_retry(&original_path).unwrap();
            let log = db.open_tree("log").unwrap();
            log.insert(1u64.to_be_bytes(), b"entry".to_vec()).unwrap();
            db.flush().unwrap();
        }

        let summary = SledLogStore::reset(&original_path).expect("reset must replace raft dir");
        let backup = summary
            .backup_path
            .expect("reset must report the retained backup path");

        assert!(original_path.exists(), "reset must recreate the raft dir");
        assert!(backup.exists(), "previous raft dir must be retained");
        assert!(
            backup.join("operator-note.txt").exists(),
            "backup must contain the previous directory contents"
        );

        let fresh = SledLogStore::new(&original_path)
            .expect("fresh raft dir must be immediately openable without sled lock race");
        assert_eq!(fresh.log.len(), 0, "fresh log tree must be empty");
        assert_eq!(fresh.meta.len(), 0, "fresh meta tree must be empty");
    }

    #[test]
    fn reset_on_empty_store_replaces_dir_and_reports_backup() {
        let dir = tempfile::tempdir().unwrap();
        // Touch a store so the on-disk layout exists, then drop.
        let _ = SledLogStore::new(dir.path()).unwrap();

        let counts = SledLogStore::reset(dir.path()).expect("reset on empty store must succeed");
        assert_eq!(counts.log_entries, None);
        assert_eq!(counts.meta_keys, None);
        assert!(counts.backup_path.as_ref().is_some_and(|p| p.exists()));
    }

    /// The committed marker round-trips across a clean close and reopen.
    /// It is a hint with no fsync of its own (forge t_deafd7c4): crash
    /// safety comes from the durable log, which
    /// `a_stale_or_missing_committed_marker_does_not_block_wal_recovery`
    /// (state_machine.rs) pins.
    #[tokio::test]
    async fn save_committed_round_trips_across_a_clean_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let committed = Some(LogId::new(CommittedLeaderId::new(11, 0), 42));

        {
            let mut store = SledLogStore::new(dir.path()).unwrap();
            <SledLogStore as openraft::storage::RaftLogStorage<FerrosRaftConfig>>::save_committed(
                &mut store, committed,
            )
            .await
            .unwrap();
            // A clean drop: sled flushes everything on close.
        }

        // Reopen and read back.
        let mut store = SledLogStore::new(dir.path()).unwrap();
        let read_back =
            <SledLogStore as openraft::storage::RaftLogStorage<FerrosRaftConfig>>::read_committed(
                &mut store,
            )
            .await
            .unwrap();
        assert_eq!(read_back, committed, "the marker survives a clean reopen");
    }

    /// W1.20: `purge` must offload sled writes to a blocking thread so the
    /// async runtime keeps making progress. Acceptance: a current_thread
    /// runtime executes a 1000-entry purge concurrently with a sibling
    /// task, and the sibling task's heartbeats keep ticking. If `purge`
    /// did its sled work synchronously on the runtime thread, the
    /// heartbeats would stall for the duration of the IO.
    #[tokio::test(flavor = "current_thread")]
    async fn purge_does_not_block_heartbeats() {
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        let mut store = SledLogStore::new(dir.path()).unwrap();

        // Pre-populate 1000 entries.
        {
            let mut batch = sled::Batch::default();
            for idx in 1u64..=1000 {
                let entry = blank_entry(1, idx);
                let key = SledLogStore::index_key(idx);
                let val = SledLogStore::serialize_entry(&entry).unwrap();
                batch.insert(&key, val);
            }
            store.log.apply_batch(batch).unwrap();
            store.log.flush().unwrap();
        }

        // Sibling heartbeat task: increments a counter every yield.
        let ticks = Arc::new(AtomicU64::new(0));
        let ticks_clone = ticks.clone();
        let stop = Arc::new(AtomicU64::new(0));
        let stop_clone = stop.clone();
        let heartbeat = tokio::spawn(async move {
            while stop_clone.load(Ordering::Relaxed) == 0 {
                ticks_clone.fetch_add(1, Ordering::Relaxed);
                tokio::task::yield_now().await;
            }
        });

        // Run the purge. With spawn_blocking inside purge, the
        // current_thread runtime is free to keep ticking the heartbeat
        // task while the sled work runs on a blocking thread.
        // Declare a durable snapshot covering the range, or the purge guard
        // refuses and this stops measuring what it means to measure.
        store
            .durable_applied
            .store(1000, std::sync::atomic::Ordering::Release);

        let purge_id = LogId::new(CommittedLeaderId::new(1, 0), 1000);
        store.purge(purge_id).await.unwrap();

        let mid_ticks = ticks.load(Ordering::Relaxed);
        // Stop the heartbeat and wait for it to finish.
        stop.store(1, Ordering::Relaxed);
        let _ = heartbeat.await;

        // The heartbeat must have made progress while purge was in
        // flight. The exact lower bound is conservative — in CI with
        // contention, even one tick proves the runtime kept advancing.
        assert!(
            mid_ticks > 0,
            "the sibling task must accumulate ticks while purge is running; \
             got {mid_ticks} — purge appears to have blocked the runtime"
        );

        // Verify purge actually purged.
        let remaining = store.try_get_log_entries(1u64..1001u64).await.unwrap();
        assert!(remaining.is_empty(), "all 1000 entries should be purged");
    }

    #[test]
    fn reset_missing_dir_creates_fresh_dir_without_backup() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("raft");

        let counts = SledLogStore::reset(&missing).expect("reset must create missing raft dir");

        assert!(missing.is_dir());
        assert_eq!(counts.log_entries, None);
        assert_eq!(counts.meta_keys, None);
        assert_eq!(counts.backup_path, None);
    }

    // -- offline log inspect / truncate (raft-log operator tooling) --------

    /// Bytes that fail every decode path (tagged, current bare, legacy
    /// pre-UpdateNodeInfo). ASCII text reproduces the real-world failure
    /// shape from bug-raft-log-bincode-format-instability: a value blob
    /// misread as an enum tag.
    fn undecodable_bytes() -> Vec<u8> {
        b"avioactive-not-a-raft-entry-written-by-a-drifted-build".to_vec()
    }

    /// Populate a store at `path` with blank entries for `indexes`, then
    /// overwrite `bad` indexes with undecodable bytes. Drops the store so
    /// the sled lock is released for the offline functions.
    async fn seed_store(path: &Path, indexes: std::ops::RangeInclusive<u64>, bad: &[u64]) {
        let mut store = SledLogStore::new(path).unwrap();
        let mut batch = sled::Batch::default();
        for idx in indexes {
            let entry = blank_entry(2, idx);
            batch.insert(
                &SledLogStore::index_key(idx),
                SledLogStore::serialize_entry(&entry).unwrap(),
            );
        }
        for &idx in bad {
            batch.insert(&SledLogStore::index_key(idx), undecodable_bytes());
        }
        store.log.apply_batch(batch).unwrap();

        let committed = Some(LogId::new(CommittedLeaderId::new(2, 0), 5));
        <SledLogStore as openraft::storage::RaftLogStorage<FerrosRaftConfig>>::save_committed(
            &mut store, committed,
        )
        .await
        .unwrap();
        let vote = Vote::new(2, 1);
        <SledLogStore as openraft::storage::RaftLogStorage<FerrosRaftConfig>>::save_vote(
            &mut store, &vote,
        )
        .await
        .unwrap();
        store.db.flush().unwrap();
    }

    #[tokio::test]
    async fn inspect_reports_healthy_log() {
        let dir = tempfile::tempdir().unwrap();
        seed_store(dir.path(), 1..=5, &[]).await;

        let report = SledLogStore::inspect(dir.path()).expect("inspect healthy store");

        assert_eq!(report.total_entries, 5);
        assert_eq!(report.decoded_entries, 5);
        assert_eq!(report.undecodable_count, 0);
        assert_eq!(report.first_index, Some(1));
        assert_eq!(report.last_index, Some(5));
        assert!(report.first_undecodable.is_none());
        assert_eq!(report.committed.map(|c| c.index), Some(5));
        assert_eq!(report.vote, Some(Vote::new(2, 1)));
        assert_eq!(report.last_purged, None);
    }

    #[tokio::test]
    async fn inspect_locates_first_undecodable_entry() {
        let dir = tempfile::tempdir().unwrap();
        // Good 1..=3 and 5; index 4 is drifted-build garbage.
        seed_store(dir.path(), 1..=5, &[4]).await;

        let report = SledLogStore::inspect(dir.path()).expect("inspect damaged store");

        assert_eq!(report.total_entries, 5);
        assert_eq!(report.decoded_entries, 4);
        assert_eq!(report.undecodable_count, 1);
        let bad = report
            .first_undecodable
            .expect("must locate the first undecodable entry");
        assert_eq!(bad.index, 4);
        assert!(!bad.error.is_empty());
        assert!(
            bad.preview_hex.starts_with("6176696f"),
            "preview must show the raw on-disk bytes, got {}",
            bad.preview_hex
        );
    }

    #[test]
    fn is_lock_contention_classifies_only_the_lock_error() {
        let lock = sled::Error::Io(std::io::Error::other(
            "could not acquire lock on \"/tmp/x/db\": WouldBlock",
        ));
        assert!(SledLogStore::is_lock_contention(&lock));
        let wouldblock = sled::Error::Io(std::io::Error::new(
            std::io::ErrorKind::WouldBlock,
            "resource temporarily unavailable",
        ));
        assert!(SledLogStore::is_lock_contention(&wouldblock));
        // A genuine corruption fault must NOT be retried.
        let corrupt = sled::Error::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "torn page",
        ));
        assert!(!SledLogStore::is_lock_contention(&corrupt));
    }

    /// Regression for the offline-open lock race (CI flake in
    /// `inspect_locates_first_undecodable_entry`): a still-releasing handle on
    /// the same path must not fail an offline open. Hold the store, start the
    /// offline open concurrently, release shortly after — `open_offline` must
    /// retry through the transient lock and succeed.
    #[tokio::test]
    async fn open_offline_retries_through_a_transient_lock() {
        let dir = tempfile::tempdir().unwrap();
        seed_store(dir.path(), 1..=3, &[]).await;

        let holder = SledLogStore::new(dir.path()).expect("hold the directory lock");
        let path = dir.path().to_path_buf();

        let store = open_after_contention_observed(holder, || {
            SledLogStore::open_offline_with_policy(&path, LockRetryPolicy::TEST_LONG)
        })
        .expect("open_offline must retry past the transient lock and succeed");
        drop(store);
    }

    /// Hold `holder`, run `open` on this thread, and drop the holder only after
    /// `open` has observed a lock-contention attempt. Event-synchronised, no
    /// sleeps: the outcome does not depend on how long the drop takes.
    fn open_after_contention_observed<T>(
        holder: SledLogStore,
        open: impl FnOnce() -> Result<T, sled::Error>,
    ) -> Result<T, sled::Error> {
        let (tx, rx) = std::sync::mpsc::channel::<u32>();
        CONTENTION_HOOK.with(|h| {
            *h.borrow_mut() = Some(std::rc::Rc::new(move |attempt| {
                // A closed receiver means the releaser already ran.
                if tx.send(attempt).is_err() {
                    tracing::debug!(attempt, "contention hook: releaser already gone");
                }
            }));
        });
        let releaser = std::thread::spawn(move || {
            rx.recv()
                .expect("opener must observe contention before release");
            drop(holder);
        });
        let result = open();
        CONTENTION_HOOK.with(|h| *h.borrow_mut() = None);
        releaser.join().expect("releaser thread");
        result
    }

    /// A live peer that never releases must still surface a typed lock error
    /// after the budget, carrying the waited duration (CL-T2c1678cb).
    #[tokio::test]
    async fn a_never_released_lock_fails_typed_after_the_budget() {
        let dir = tempfile::tempdir().unwrap();
        seed_store(dir.path(), 1..=3, &[]).await;
        let _holder = SledLogStore::new(dir.path()).expect("hold the directory lock");
        let policy = LockRetryPolicy {
            initial: Duration::from_millis(5),
            max_backoff: Duration::from_millis(20),
            budget: Duration::from_millis(150),
            max_attempts: u32::MAX,
        };

        let started = std::time::Instant::now();
        let err = SledLogStore::open_sled_db_with_policy(dir.path(), policy)
            .expect_err("a held lock must not open");

        assert!(
            SledLogStore::is_lock_contention(&err),
            "typed lock error: {err}"
        );
        assert!(
            started.elapsed() >= policy.budget,
            "must wait out the budget"
        );
        assert!(
            err.to_string().contains("attempts over"),
            "waited duration: {err}"
        );
    }

    /// `SledLogStore::new` must retry through a *transient* directory-lock
    /// contention (sled's `EWOULDBLOCK`), not fail hard. The online open is
    /// used on a fresh/just-released data dir where another handle may still be
    /// releasing sled's lock, or where heavy parallel I/O makes the `flock`
    /// momentarily return `Resource temporarily unavailable`. A live peer holds
    /// the lock for its whole lifetime (≫ the ~500 ms retry budget), so a real
    /// dual-open conflict still surfaces an error — only the millisecond-scale
    /// transient is absorbed. (Fixes the CI `WouldBlock` panics on a fresh
    /// tempdir; see ../specs/bug-idle-cpu-spin-3cores.md follow-ups.)
    #[tokio::test]
    async fn new_retries_through_a_transient_lock() {
        let dir = tempfile::tempdir().unwrap();
        seed_store(dir.path(), 1..=3, &[]).await;

        let holder = SledLogStore::new(dir.path()).expect("hold the directory lock");
        let path = dir.path().to_path_buf();

        // Released only after contention was observed, under the test-only
        // long budget (CL-T2c1678cb: the old 120 ms sleep raced a 500 ms
        // budget and lost under load; production keeps the 500 ms budget).
        let store = open_after_contention_observed(holder, || {
            SledLogStore::new_with_policy(&path, LockRetryPolicy::TEST_LONG)
        })
        .expect("new() must retry past the transient lock and succeed");
        drop(store);
    }

    #[tokio::test]
    async fn truncate_from_removes_tail_and_clamps_committed() {
        let dir = tempfile::tempdir().unwrap();
        // committed=5 (set by seed_store); truncate from 4.
        seed_store(dir.path(), 1..=5, &[4]).await;

        let report = SledLogStore::truncate_from(dir.path(), 4).expect("truncate damaged tail");

        assert_eq!(report.removed_entries, 2);
        assert_eq!(report.first_removed_index, Some(4));
        assert_eq!(report.new_last_index, Some(3));
        assert_eq!(report.committed_before.map(|c| c.index), Some(5));
        assert_eq!(
            report.committed_after.map(|c| c.index),
            Some(3),
            "committed marker must be clamped to the new last entry"
        );

        // Re-open and verify on-disk state matches the report.
        let mut store = SledLogStore::new(dir.path()).unwrap();
        let remaining = store.try_get_log_entries(1u64..10u64).await.unwrap();
        assert_eq!(remaining.len(), 3);
        assert_eq!(remaining.last().unwrap().log_id.index, 3);
        let committed =
            <SledLogStore as openraft::storage::RaftLogStorage<FerrosRaftConfig>>::read_committed(
                &mut store,
            )
            .await
            .unwrap();
        assert_eq!(committed.map(|c| c.index), Some(3));
    }

    #[tokio::test]
    async fn truncate_from_to_empty_log_clamps_committed_to_last_purged() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut store = SledLogStore::new(dir.path()).unwrap();
            // Snapshot covered through 2; live entries 3..=4.
            let purged: LogId<u64> = LogId::new(CommittedLeaderId::new(1, 0), 2);
            SledLogStore::save_meta(&store.meta, META_LAST_PURGED, &purged).unwrap();
            let mut batch = sled::Batch::default();
            for idx in 3u64..=4 {
                let entry = blank_entry(1, idx);
                batch.insert(
                    &SledLogStore::index_key(idx),
                    SledLogStore::serialize_entry(&entry).unwrap(),
                );
            }
            store.log.apply_batch(batch).unwrap();
            let committed = Some(LogId::new(CommittedLeaderId::new(1, 0), 4));
            <SledLogStore as openraft::storage::RaftLogStorage<FerrosRaftConfig>>::save_committed(
                &mut store, committed,
            )
            .await
            .unwrap();
            store.db.flush().unwrap();
        }

        let report = SledLogStore::truncate_from(dir.path(), 3).expect("truncate to empty");

        assert_eq!(report.removed_entries, 2);
        assert_eq!(report.new_last_index, None);
        assert_eq!(
            report.committed_after.map(|c| c.index),
            Some(2),
            "with an empty log the committed marker must fall back to last_purged"
        );
    }

    /// The decode error surfaced through openraft's fatal must name the
    /// entry index and the recovery tooling, so the 3 AM operator is not
    /// left with a bare bincode message (per
    /// bug-raft-log-bincode-format-instability item 4).
    #[tokio::test]
    async fn decode_error_names_entry_index_and_recovery_tool() {
        let dir = tempfile::tempdir().unwrap();
        seed_store(dir.path(), 6..=8, &[7]).await;

        let mut store = SledLogStore::new(dir.path()).unwrap();
        let err = store
            .try_get_log_entries(6u64..9u64)
            .await
            .expect_err("entry 7 is undecodable");
        let msg = err.to_string();
        assert!(
            msg.contains("raft log entry 7"),
            "error must name the failing index, got: {msg}"
        );
        assert!(
            msg.contains("ferrosa-ctl raft log-inspect"),
            "error must name the recovery tooling, got: {msg}"
        );
    }

    // -- golden-file decode gate (CI format-drift tripwire) -----------------

    /// Deterministic, representative entry set for the golden fixture.
    /// Covers blank, membership, and Normal payloads across the RaftOp
    /// variants whose embedded types have historically drifted
    /// (NodeInfo, IndexMetadata + FilterPredicate single/conjunction).
    fn golden_entries() -> Vec<Entry<FerrosRaftConfig>> {
        use ferrosa_index::{FilterClause, FilterOp, FilterPredicate, IndexType};

        fn cmd(index: u64, op: RaftOp) -> Entry<FerrosRaftConfig> {
            Entry {
                log_id: LogId::new(CommittedLeaderId::new(3, 1), index),
                payload: EntryPayload::Normal(RaftCommand {
                    op,
                    schema_version: Uuid::from_u128(0xFE01u128 + index as u128),
                }),
            }
        }
        let node = NodeInfo {
            host_id: Uuid::from_u128(0xAA),
            addr: "10.0.0.1:7000".to_string(),
            data_center: "dc1".to_string(),
            rack: "rack1".to_string(),
            state: NodeState::Normal,
            cql_broadcast: Some("10.0.0.1:9042".to_string()),
        };
        let single_idx = IndexMetadata {
            keyspace: "ks".into(),
            table: "tbl".into(),
            name: "idx_single".into(),
            index_type: IndexType::Filtered,
            target_columns: vec!["status".into()],
            filter_predicate: Some(FilterPredicate::single(0, FilterOp::Eq, b"active".to_vec())),
            options: std::collections::HashMap::new(),
        };
        let conj_idx = IndexMetadata {
            filter_predicate: Some(FilterPredicate::conjunction(vec![
                FilterClause::new(0, FilterOp::Eq, b"active".to_vec()),
                FilterClause::new(2, FilterOp::Gt, b"100".to_vec()),
            ])),
            name: "idx_conj".into(),
            ..single_idx.clone()
        };

        let membership = openraft::Membership::<u64, openraft::BasicNode>::new(
            vec![[1u64, 2, 3].into_iter().collect()],
            [
                (1u64, openraft::BasicNode::new("10.0.0.1:7000")),
                (2u64, openraft::BasicNode::new("10.0.0.2:7000")),
                (3u64, openraft::BasicNode::new("10.0.0.3:7000")),
            ]
            .into_iter()
            .collect::<BTreeMap<_, _>>(),
        );

        vec![
            blank_entry(3, 1),
            Entry {
                log_id: LogId::new(CommittedLeaderId::new(3, 1), 2),
                payload: EntryPayload::Membership(membership),
            },
            cmd(3, RaftOp::JoinNode(node.clone())),
            cmd(4, RaftOp::UpdateNodeInfo(node)),
            cmd(
                5,
                RaftOp::AssignTokens {
                    node_id: 42,
                    tokens: vec![-9_223_372_036_854_775_808, 0, 9_223_372_036_854_775_807],
                },
            ),
            cmd(
                6,
                RaftOp::SetNodeState {
                    node_id: 42,
                    state: NodeState::Leaving,
                },
            ),
            cmd(7, RaftOp::LeaveNode { node_id: 42 }),
            cmd(
                8,
                RaftOp::ApproveNode {
                    host_id: Uuid::from_u128(0xBB),
                },
            ),
            cmd(9, RaftOp::CreateIndex(single_idx)),
            cmd(10, RaftOp::CreateIndex(conj_idx)),
            cmd(
                11,
                RaftOp::DropIndex {
                    keyspace: "ks".into(),
                    table: "tbl".into(),
                    index: "idx_single".into(),
                },
            ),
            cmd(12, RaftOp::DropKeyspace("ks".into())),
            cmd(
                13,
                RaftOp::DropTable {
                    keyspace: "ks".into(),
                    table: "tbl".into(),
                },
            ),
        ]
    }

    /// CI gate: raft log entry bytes written by a previous build of this
    /// crate must decode forever. The fixture freezes serialize_entry
    /// output at the time it was generated; if this test fails, the
    /// current change altered the persisted wire format and WILL brick
    /// existing clusters on upgrade (see
    /// specs/implemented/bug-raft-log-bincode-format-instability.md).
    ///
    /// Regenerate ONLY for an intentional, version-bumped format change:
    /// `FERROSA_REGEN_RAFT_GOLDEN=1 cargo test -p ferrosa-cluster golden_raft_log_entries_decode`
    #[test]
    fn golden_raft_log_entries_decode() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/raft_log_entries_golden_v1.bin");

        let blobs: Vec<Vec<u8>> = if std::env::var_os("FERROSA_REGEN_RAFT_GOLDEN").is_some() {
            let blobs: Vec<Vec<u8>> = golden_entries()
                .iter()
                .map(|e| SledLogStore::serialize_entry(e).unwrap())
                .collect();
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(&path, bincode::serialize(&blobs).unwrap()).unwrap();
            blobs
        } else {
            let raw = fs::read(&path).unwrap_or_else(|e| {
                panic!(
                    "golden raft log fixture missing at {} ({e}); regenerate with \
                     FERROSA_REGEN_RAFT_GOLDEN=1 cargo test -p ferrosa-cluster \
                     golden_raft_log_entries_decode",
                    path.display()
                )
            });
            bincode::deserialize(&raw).expect("golden fixture container must decode")
        };

        let expected = golden_entries();
        assert_eq!(blobs.len(), expected.len(), "fixture entry count drifted");

        for (i, blob) in blobs.iter().enumerate() {
            let entry = SledLogStore::deserialize_entry(blob).unwrap_or_else(|e| {
                panic!(
                    "golden raft log entry {i} (index {}) no longer decodes — this \
                     change altered the persisted raft log wire format and will brick \
                     existing clusters on upgrade. Either restore wire compatibility \
                     or add a format byte in raft::entry_frame with a decode path for the old one. Error: {e}",
                    expected[i].log_id.index
                )
            });
            assert_eq!(
                entry.log_id, expected[i].log_id,
                "golden entry {i} decoded to a different log id"
            );
        }

        // Spot-check the drift-prone embedded types survived.
        let decoded_conj = SledLogStore::deserialize_entry(&blobs[9]).unwrap();
        match decoded_conj.payload {
            EntryPayload::Normal(RaftCommand {
                op: RaftOp::CreateIndex(meta),
                ..
            }) => {
                let pred = meta.filter_predicate.expect("conjunction predicate");
                assert_eq!(pred.clauses().len(), 2, "conjunction clauses must survive");
            }
            other => panic!("golden entry 9 must be CreateIndex, got {other:?}"),
        }
    }

    /// Build a log holding exactly `indexes`, in one batch.
    fn store_holding(indexes: impl IntoIterator<Item = u64>) -> (tempfile::TempDir, SledLogStore) {
        let dir = tempfile::tempdir().unwrap();
        let store = SledLogStore::new(dir.path()).unwrap();
        let mut batch = sled::Batch::default();
        for idx in indexes {
            let entry = blank_entry(1, idx);
            batch.insert(
                &SledLogStore::index_key(idx),
                SledLogStore::serialize_entry(&entry).unwrap(),
            );
        }
        store.log.apply_batch(batch).unwrap();
        (dir, store)
    }

    /// A log with an INTERNAL HOLE -- a contiguous block of entries missing from
    /// the middle, above the purge point -- must not be reported as usable.
    ///
    /// This is the shape that stranded node2 on 2026-10-14: entries 48182..=49871
    /// were absent while the log otherwise spanned 46864..50870, so openraft asked
    /// for index 48866, got `None`, and failed Fatal at boot. The node then refused
    /// every peer and stayed down while the cluster served on 2 of 3.
    ///
    /// The defect it pins: the applied/purged pair is perfectly healthy here, so a
    /// classification that reads only those two calls this node usable and hands it
    /// to openraft, which cannot replay a single entry past the gap.
    #[test]
    fn a_log_with_an_internal_hole_is_not_reported_usable() {
        let (_dir, store) = store_holding((1u64..=4).chain(8u64..=10));

        let purged = store
            .last_purged_log_id()
            .unwrap()
            .map(|log_id| log_id.index);
        assert_eq!(purged, None, "nothing was purged in this fixture");

        // The store must surface the hole, and name its exact range.
        let gap = store.log_gap().unwrap();
        assert_eq!(
            gap,
            Some((5, 7)),
            "entries 5..=7 are absent from a log spanning 1..=10"
        );

        // ...and the classification must act on it rather than on the healthy pair.
        let verdict = crate::raft::local_state::classify_local_raft_state(Some(10), purged, gap);
        assert_ne!(
            verdict,
            crate::raft::local_state::LocalRaftState::Usable,
            "a node that cannot replay its log must not be told it is usable"
        );
        assert_eq!(
            verdict,
            crate::raft::local_state::LocalRaftState::LogHasGap { from: 5, to: 7 },
            "the verdict must name the hole, so the boot log says what is wrong"
        );
    }

    /// The negative control for the guard above. A detector that always answered
    /// `Some` would satisfy the hole test while resetting the Raft state of every
    /// healthy node at boot -- destroying state that had nothing wrong with it.
    ///
    /// Without this case the hole test proves only that the detector fires, never
    /// that it stays silent when it should.
    #[test]
    fn a_contiguous_log_is_never_reported_as_gapped() {
        let (_dir, store) = store_holding(1u64..=10);
        assert_eq!(
            store.log_gap().unwrap(),
            None,
            "every index from 1 to 10 is present, so there is no hole"
        );
    }

    /// A purged prefix is DELIBERATE absence, not loss: those entries were deleted
    /// once a snapshot covered them. Reporting it as a hole would reset a node that
    /// is working correctly, which is the same failure as the false positive above.
    #[tokio::test]
    async fn a_purged_prefix_is_not_a_hole() {
        use openraft::storage::RaftLogStorage;

        let (_dir, mut store) = store_holding(5u64..=10);
        store
            .durable_applied
            .store(10, std::sync::atomic::Ordering::Release);
        store
            .purge(LogId::new(CommittedLeaderId::new(1, 0), 4))
            .await
            .unwrap();

        assert_eq!(
            store
                .last_purged_log_id()
                .unwrap()
                .map(|log_id| log_id.index),
            Some(4),
            "the purge point must be recorded for this fixture to mean anything"
        );
        assert_eq!(
            store.log_gap().unwrap(),
            None,
            "entries 1..=4 were purged on purpose, so their absence is not a hole"
        );
    }

    /// The head of the range: entries lost ABOVE the purge point but before the
    /// first surviving one are a hole too, and are the shape a middle-only scan
    /// would miss.
    #[tokio::test]
    async fn entries_lost_just_above_the_purge_point_are_a_hole() {
        use openraft::storage::RaftLogStorage;

        let (_dir, mut store) = store_holding(5u64..=10);
        store
            .durable_applied
            .store(10, std::sync::atomic::Ordering::Release);
        // Purge to 2, so 3 and 4 are expected but absent.
        store
            .purge(LogId::new(CommittedLeaderId::new(1, 0), 2))
            .await
            .unwrap();

        assert_eq!(
            store.log_gap().unwrap(),
            Some((3, 4)),
            "entries 3..=4 sit above the purge point and are absent"
        );
    }
}

#[cfg(test)]
#[path = "wire_compat/log_entry_tests.rs"]
mod log_entry_wire_compat_tests;

#[cfg(test)]
#[path = "wire_compat/char_width_log_entry_tests.rs"]
mod char_width_log_entry_wire_compat_tests;

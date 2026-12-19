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

//! Logged batch coordination -- 3-phase batchlog protocol.
//!
//! Phase 1: Write BatchlogEntry to batchlog replicas (2 nodes, or local-only).
//! Phase 2: Fan out all mutations to their respective replicas.
//! Phase 3: Delete BatchlogEntry from batchlog replicas.
//!
//! If the coordinator crashes between phases, the background replay task
//! on the batchlog replicas will detect the stale entry and replay the
//! mutations.

use std::sync::Arc;

use futures::stream::{FuturesUnordered, StreamExt};
use tokio::sync::Semaphore;
use uuid::Uuid;

use ferrosa_net::task_pool::TaskPool;
use ferrosa_storage::batchlog::BatchlogEntry;
use ferrosa_storage::column_layout::PlannedRow;
use ferrosa_storage::Mutation;

use super::ClusterCoordinator;

/// Default maximum concurrent mutations within a single batch. Lower
/// than the global write semaphore (128) to prevent one large batch
/// from consuming all capacity. Operators can tune via
/// `FERROSA_BATCH_CONCURRENCY`; zero or unparseable values fall back
/// to the default.
pub const DEFAULT_BATCH_CONCURRENCY: usize = 32;

/// Resolved batch concurrency. Re-read on each batch so a runtime
/// env-var change takes effect at the next batch boundary.
fn batch_concurrency() -> usize {
    std::env::var("FERROSA_BATCH_CONCURRENCY")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_BATCH_CONCURRENCY)
}

impl ClusterCoordinator {
    /// Coordinate a logged batch across the cluster.
    ///
    /// Implements the 3-phase batchlog protocol:
    /// 1. Write batchlog entry to batchlog replicas.
    /// 2. Fan out individual mutations to their replicas (using `coordinate_write`).
    /// 3. Delete batchlog entry from batchlog replicas.
    pub async fn coordinate_logged_batch(
        &self,
        mutations: Vec<Mutation>,
    ) -> crate::error::Result<()> {
        if mutations.is_empty() {
            return Ok(());
        }

        let batch_id = Uuid::new_v4();
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;

        let layouts = mutations
            .iter()
            .map(|m| crate::row_layout::planned_columns(m).map(|layout| Some(Arc::clone(layout))))
            .collect::<crate::error::Result<Vec<_>>>()?;
        let entry = BatchlogEntry {
            id: batch_id,
            created_at: now_ms,
            mutations: mutations.clone(),
            layouts,
        };

        // Phase 1: Write to batchlog.
        self.write_batchlog(&entry).await?;

        // Phase 2: Fan out mutations with bounded concurrency. Using
        // FuturesUnordered + Semaphore instead of sequential await prevents
        // a large batch from blocking the coordinator for the full serial
        // duration, while the semaphore cap prevents one batch from consuming
        // all write capacity.
        let sem = Arc::new(Semaphore::new(batch_concurrency()));
        let mut futs = FuturesUnordered::new();

        for m in &mutations {
            let table_id = ferrosa_storage::TableId::new(m.keyspace.as_str(), m.table.as_str());
            for row in &m.rows {
                let permit = sem.clone().acquire_owned().await.map_err(|_| {
                    crate::error::ClusterError::Internal("batch semaphore closed".to_string())
                })?;
                let key = m.key.clone();
                let row = PlannedRow::new(
                    Arc::clone(row),
                    Arc::clone(crate::row_layout::planned_columns(m)?),
                );
                let ts = m.timestamp;
                let tid = table_id.clone();
                futs.push(async move {
                    let result = self.coordinate_write(&tid, &key, row, ts).await;
                    drop(permit);
                    result
                });
            }
        }

        let mut result = Ok(());
        while let Some(res) = futs.next().await {
            if let Err(e) = res {
                result = Err(e);
                // Don't break — let in-flight futures complete to avoid cancel-safety issues.
            }
        }

        // Phase 3: Delete batchlog entry ONLY if all mutations succeeded.
        // On partial failure, keep the entry so the background replay task
        // can retry the failed mutations. Previously, the batchlog was
        // always deleted — if the client retried, successful mutations
        // were applied twice with no idempotency protection.
        if result.is_ok() {
            self.delete_batchlog(batch_id).await?;
        } else {
            tracing::warn!(
                %batch_id,
                "batch had partial failure — keeping batchlog entry for replay"
            );
        }

        result
    }

    /// Write a batchlog entry to batchlog replicas.
    ///
    /// In single-node / single-DC mode, writes to the local batchlog.
    /// In multi-node mode, also sends `BatchlogWrite` to remote batchlog
    /// replicas on a best-effort basis.
    async fn write_batchlog(&self, entry: &BatchlogEntry) -> crate::error::Result<()> {
        // Always write to local batchlog.
        if let Some(batchlog) = self.storage.batchlog() {
            batchlog.write_entry(entry.clone()).map_err(|e| {
                crate::error::ClusterError::Internal(format!("batchlog write failed: {e}"))
            })?;
        }

        // Best-effort write to remote batchlog replicas.
        let ring = self.ring.load();
        let batchlog_replicas = ring.select_batchlog_replicas(self.local_node_id, 2);
        drop(ring);

        let payload = bytes::Bytes::from(entry.serialize());
        for host_id in batchlog_replicas {
            if let Err(e) = self
                .peer_manager
                .send(
                    host_id,
                    ferrosa_net::message::Message::BatchlogWrite(payload.clone()),
                    ferrosa_net::codec::Lane::Data,
                )
                .await
            {
                tracing::warn!(
                    peer = %host_id,
                    "failed to send batchlog write to remote replica: {e}"
                );
            }
        }

        Ok(())
    }

    /// Delete a batchlog entry from batchlog replicas.
    async fn delete_batchlog(&self, batch_id: Uuid) -> crate::error::Result<()> {
        // Local batchlog delete.
        if let Some(batchlog) = self.storage.batchlog() {
            batchlog.delete_entry(batch_id).map_err(|e| {
                crate::error::ClusterError::Internal(format!("batchlog delete failed: {e}"))
            })?;
        }

        // Best-effort delete on remote batchlog replicas.
        let ring = self.ring.load();
        let batchlog_replicas = ring.select_batchlog_replicas(self.local_node_id, 2);
        drop(ring);

        let payload = bytes::Bytes::copy_from_slice(batch_id.as_bytes());
        for host_id in batchlog_replicas {
            if let Err(e) = self
                .peer_manager
                .send(
                    host_id,
                    ferrosa_net::message::Message::BatchlogDelete(payload.clone()),
                    ferrosa_net::codec::Lane::Data,
                )
                .await
            {
                tracing::warn!(
                    peer = %host_id,
                    "failed to send batchlog delete to remote replica: {e}"
                );
            }
        }

        Ok(())
    }
}

// ---------------------------------------------------------------------------
// RPC Handlers for batchlog messages
// ---------------------------------------------------------------------------

use bytes::Bytes;

use ferrosa_net::message::Message;
use ferrosa_net::rpc::handler::{PeerId, RpcHandler};
use ferrosa_storage::engine::StorageEngine;

/// RPC handler that receives `BatchlogWrite` messages and stores them
/// in the local batchlog.
pub struct BatchlogWriteHandler {
    storage: Arc<StorageEngine>,
}

impl BatchlogWriteHandler {
    pub fn new(storage: Arc<StorageEngine>) -> Self {
        Self { storage }
    }
}

#[async_trait::async_trait]
impl RpcHandler for BatchlogWriteHandler {
    async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
        let body = match msg {
            Message::BatchlogWrite(b) => b,
            _ => return None,
        };

        let entry = match BatchlogEntry::deserialize(&body) {
            Ok(e) => e,
            Err(e) => {
                tracing::warn!("batchlog write handler: deserialize failed: {e}");
                return None;
            }
        };

        if let Some(batchlog) = self.storage.batchlog() {
            if let Err(e) = batchlog.write_entry(entry) {
                tracing::warn!("batchlog write handler: store failed: {e}");
                return None;
            }
        }

        // ACK with empty BatchlogWrite response.
        Some(Message::BatchlogWrite(Bytes::new()))
    }
}

/// RPC handler that receives `BatchlogDelete` messages and removes entries
/// from the local batchlog.
pub struct BatchlogDeleteHandler {
    storage: Arc<StorageEngine>,
}

impl BatchlogDeleteHandler {
    pub fn new(storage: Arc<StorageEngine>) -> Self {
        Self { storage }
    }
}

#[async_trait::async_trait]
impl RpcHandler for BatchlogDeleteHandler {
    async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
        let body = match msg {
            Message::BatchlogDelete(b) => b,
            _ => return None,
        };

        if body.len() < 16 {
            tracing::warn!("batchlog delete handler: body too short for UUID");
            return None;
        }

        let mut uuid_bytes = [0u8; 16];
        uuid_bytes.copy_from_slice(&body[..16]);
        let batch_id = Uuid::from_bytes(uuid_bytes);

        if let Some(batchlog) = self.storage.batchlog() {
            if let Err(e) = batchlog.delete_entry(batch_id) {
                tracing::warn!("batchlog delete handler: remove failed: {e}");
                return None;
            }
        }

        // ACK with empty BatchlogDelete response.
        Some(Message::BatchlogDelete(Bytes::new()))
    }
}

/// RPC handler that receives `BatchlogReplay` messages and applies the
/// contained mutations to local storage.
pub struct BatchlogReplayHandler {
    storage: Arc<StorageEngine>,
}

impl BatchlogReplayHandler {
    pub fn new(storage: Arc<StorageEngine>) -> Self {
        Self { storage }
    }
}

#[async_trait::async_trait]
impl RpcHandler for BatchlogReplayHandler {
    async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
        let body = match msg {
            Message::BatchlogReplay(b) => b,
            _ => return None,
        };

        let entry = match BatchlogEntry::deserialize(&body) {
            Ok(e) => e,
            Err(e) => {
                tracing::warn!("batchlog replay handler: deserialize failed: {e}");
                return None;
            }
        };

        // No ACK unless every mutation is stored: the sender keeps its entry.
        let batch_id = entry.id;
        if let Err(e) = apply_entry(&self.storage, entry) {
            tracing::error!(%batch_id, "batchlog replay handler: entry not applied, no ACK: {e}");
            return None;
        }
        Some(Message::BatchlogReplay(Bytes::new()))
    }
}

/// Store every mutation of `entry` under this node's columns. An entry that
/// names a column this node does not have is refused before any of it is
/// stored: the column may be one whose `ALTER` has not reached this node.
/// Storing a row twice is harmless, so a failed entry can be tried again.
fn apply_entry(storage: &StorageEngine, mut entry: BatchlogEntry) -> Result<(), String> {
    let layouts = std::mem::take(&mut entry.layouts);
    for (index, m) in entry.mutations.iter_mut().enumerate() {
        let layout = layouts.get(index).and_then(Option::as_deref);
        crate::row_layout::map_to_local(storage, m, layout).map_err(|e| {
            crate::row_layout::note_refused();
            format!("{}.{}: {e}", m.keyspace, m.table)
        })?;
    }
    for m in entry.mutations {
        let table_id = ferrosa_storage::TableId::new(m.keyspace.as_str(), m.table.as_str());
        let columns = crate::row_layout::planned_columns(&m)
            .map_err(|e| e.to_string())?
            .clone();
        for row in m.rows {
            storage
                .write_planned(&table_id, &m.key, row, m.timestamp, &columns)
                .map_err(|e| format!("{table_id}: {e}"))?;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Background batchlog replay task
// ---------------------------------------------------------------------------

/// Background task that scans the local batchlog for stale entries and
/// replays them by applying their mutations to local storage.
///
/// This handles the crash recovery case: if a coordinator wrote a batchlog
/// entry but crashed before completing the batch, a batchlog replica's
/// replay task will eventually apply the mutations.
pub struct BatchlogReplayTask;

impl BatchlogReplayTask {
    /// Run a single scan-and-replay pass. Called periodically by the
    /// background maintenance loop.
    pub fn run_once(storage: &StorageEngine) -> Result<(), String> {
        let batchlog = match storage.batchlog() {
            Some(b) => b,
            None => return Ok(()),
        };

        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;

        let stale = batchlog.scan_stale(now_ms);

        let found = stale.len();
        let mut replayed = 0usize;
        for entry in stale {
            let batch_id = entry.id;
            if let Err(e) = apply_entry(storage, entry) {
                tracing::error!(%batch_id, "batchlog replay: entry kept for the next pass: {e}");
                continue;
            }
            batchlog.delete_entry(batch_id)?;
            replayed += 1;
        }

        if found > 0 {
            tracing::info!(found, replayed, "batchlog replay: stale entries");
        }

        Ok(())
    }

    /// Spawn the background replay loop. Runs `run_once()` every
    /// `interval` until the shutdown receiver signals.
    pub fn spawn(
        storage: Arc<StorageEngine>,
        interval: std::time::Duration,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        TaskPool::current("batchlog-replay").spawn(async move {
            loop {
                tokio::select! {
                    result = shutdown.changed() => {
                        if result.is_err() || *shutdown.borrow() {
                            tracing::info!("batchlog replay task: shutting down");
                            break;
                        }
                    }
                    _ = tokio::time::sleep(interval) => {
                        if let Err(e) = Self::run_once(&storage) {
                            tracing::warn!("batchlog replay task error: {e}");
                        }
                    }
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consistency::ConsistencyLevel;
    use crate::ring::TokenRing;
    use arc_swap::ArcSwap;
    use ferrosa_common::key::DecoratedKey;
    use ferrosa_common::schema::{ColumnDefinition, TableSchema};
    use ferrosa_common::{CellValue, PartitionKey, Token};
    use ferrosa_net::peer::PeerManager;
    use ferrosa_net::rpc::handler::PeerId;
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
    use ferrosa_storage::engine::StorageEngine;
    use ferrosa_storage::{
        CommitLogConfig, CompactionConfig, Mutation, StorageEngineConfig, TableId,
    };
    use std::sync::Arc;

    fn test_storage(dir: &std::path::Path) -> Arc<StorageEngine> {
        let config = StorageEngineConfig {
            commit_log: CommitLogConfig {
                log_dir: dir.to_path_buf(),
                checkpoint_dir: dir.to_path_buf(),
                archive: None,
                ..CommitLogConfig::default()
            },
            compaction: CompactionConfig::from_env(dir.join("compaction")),
            object_store: None,
            local_cache_max_bytes: 1024 * 1024,
            local_disk_free_reserve_bytes: 0,
            flush_threshold_bytes: 4096,
            memtable_backpressure_bytes: u64::MAX,
            flush_max_age_secs: 5,
            data_dir: dir.to_path_buf(),
            index_backend: ferrosa_storage::index::IndexBackendConfig::Local,
            auth_enabled: false,
            auth_warn: false,
            write_verify: false,
            max_pending_replay_mutations_without_schema: 1024,
            memtable_num_shards: 64,
            cache_hot_window_secs: 900,
        };
        Arc::new(StorageEngine::new(config, None).unwrap())
    }

    fn make_node(addr: &str) -> crate::raft::NodeInfo {
        crate::raft::NodeInfo {
            host_id: uuid::Uuid::new_v4(),
            addr: addr.to_string(),
            data_center: "dc1".to_string(),
            rack: "rack1".to_string(),
            state: crate::raft::NodeState::Normal,
            cql_broadcast: None,
        }
    }

    fn test_key() -> DecoratedKey {
        DecoratedKey {
            token: Token(42),
            key: PartitionKey::new(vec![1, 2, 3]),
        }
    }

    fn test_row() -> Row {
        Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(b"hello".to_vec(), 1000))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1000),
        }
    }

    fn register_test_table(storage: &StorageEngine) {
        let schema = TableSchema {
            keyspace: "test_ks".to_string(),
            table: "test_tbl".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![ColumnDefinition {
                name: "val".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            }],
            extensions: Default::default(),
        };
        storage.register_table(schema).unwrap();
    }

    struct NoopListener;
    impl ferrosa_net::peer::PeerEventListener for NoopListener {
        fn on_peer_connected(&self, _peer: PeerId) {}
        fn on_peer_disconnected(&self, _peer: PeerId) {}
        fn on_peer_suspected(&self, _peer: PeerId) {}
        fn on_peer_recovered(&self, _peer_id: uuid::Uuid) {}
        fn on_peer_failed(&self, _peer_id: uuid::Uuid) {}
    }

    fn noop_peer_manager() -> Arc<PeerManager> {
        Arc::new(PeerManager::new(
            Arc::new(ferrosa_net::config::NetConfig::default()),
            uuid::Uuid::new_v4(),
            Arc::new(NoopListener),
        ))
    }

    #[tokio::test]
    async fn coordinate_logged_batch_local_only() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let batchlog = storage.batchlog().unwrap();

        let local_node_id = 1u64;
        let mut ring = TokenRing::new();
        ring.add_node(local_node_id, make_node("10.0.0.1:7000"));
        ring.assign_tokens(local_node_id, &[0, 100, 200]);

        let coordinator = ClusterCoordinator::new(
            Arc::new(ArcSwap::from_pointee(ring)),
            noop_peer_manager(),
            local_node_id,
            storage.clone(),
            1,
            ConsistencyLevel::One,
        );

        let mutations = vec![Mutation {
            layout: Some(
                storage
                    .column_layout(&TableId::new("test_ks", "test_tbl"))
                    .unwrap(),
            ),
            mutation_id: [0x92u8; 16],
            keyspace: "test_ks".into(),
            table: "test_tbl".into(),
            key: test_key(),
            rows: smallvec::smallvec![Arc::new(test_row())],
            timestamp: 1000,
        }];

        coordinator
            .coordinate_logged_batch(mutations)
            .await
            .unwrap();

        // Batchlog should be empty (entry was deleted after success).
        assert_eq!(batchlog.entry_count(), 0);

        // Mutation should be visible in storage.
        let table_id = TableId::new("test_ks", "test_tbl");
        let result = storage.read(&table_id, &test_key()).unwrap();
        assert!(result.is_some());
    }

    #[tokio::test]
    async fn batchlog_write_handler_stores_entry() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());

        let handler = BatchlogWriteHandler::new(storage.clone());

        let entry = BatchlogEntry {
            id: Uuid::new_v4(),
            created_at: 1000,
            mutations: vec![],
            layouts: vec![],
        };
        let entry_id = entry.id;
        let payload = Bytes::from(entry.serialize());
        let msg = Message::BatchlogWrite(payload);

        let peer_id = (Uuid::new_v4(), "127.0.0.1:7000".parse().unwrap());
        let response = handler.handle(peer_id, msg).await;

        // Should ACK with a BatchlogWrite response (empty body = success).
        assert!(response.is_some());

        // Entry should be in the local batchlog.
        let batchlog = storage.batchlog().unwrap();
        assert_eq!(batchlog.entry_count(), 1);
        assert!(batchlog.get_entry(entry_id).is_some());
    }

    #[tokio::test]
    async fn batchlog_delete_handler_removes_entry() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());

        let batchlog = storage.batchlog().unwrap();
        let batch_id = Uuid::new_v4();
        batchlog
            .write_entry(BatchlogEntry {
                id: batch_id,
                created_at: 1000,
                mutations: vec![],
                layouts: vec![],
            })
            .unwrap();
        assert_eq!(batchlog.entry_count(), 1);

        let handler = BatchlogDeleteHandler::new(storage.clone());
        let payload = Bytes::copy_from_slice(batch_id.as_bytes());
        let msg = Message::BatchlogDelete(payload);

        let peer_id = (Uuid::new_v4(), "127.0.0.1:7000".parse().unwrap());
        let response = handler.handle(peer_id, msg).await;

        assert!(response.is_some());
        assert_eq!(batchlog.entry_count(), 0);
    }

    #[tokio::test]
    async fn batchlog_replay_handler_applies_mutations() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let handler = BatchlogReplayHandler::new(storage.clone());

        let entry = BatchlogEntry {
            id: Uuid::new_v4(),
            created_at: 1000,
            mutations: vec![Mutation {
                layout: None,
                mutation_id: [0x93u8; 16],
                keyspace: "test_ks".into(),
                table: "test_tbl".into(),
                key: test_key(),
                rows: smallvec::smallvec![Arc::new(test_row())],
                timestamp: 1000,
            }],
            layouts: vec![],
        };
        let payload = Bytes::from(entry.serialize());
        let msg = Message::BatchlogReplay(payload);

        let peer_id = (Uuid::new_v4(), "127.0.0.1:7000".parse().unwrap());
        let response = handler.handle(peer_id, msg).await;

        assert!(response.is_some());

        // Mutation should be visible in storage.
        let table_id = TableId::new("test_ks", "test_tbl");
        let result = storage.read(&table_id, &test_key()).unwrap();
        assert!(result.is_some());
    }

    #[tokio::test]
    async fn batchlog_replay_task_replays_stale_entries() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        // Write a stale batchlog entry (created_at = 0, threshold = 20_000ms).
        let batchlog = storage.batchlog().unwrap();
        let batch_id = Uuid::new_v4();
        batchlog
            .write_entry(BatchlogEntry {
                id: batch_id,
                created_at: 0,
                mutations: vec![Mutation {
                    layout: None,
                    mutation_id: [0x94u8; 16],
                    keyspace: "test_ks".into(),
                    table: "test_tbl".into(),
                    key: test_key(),
                    rows: smallvec::smallvec![Arc::new(test_row())],
                    timestamp: 1000,
                }],
                layouts: vec![],
            })
            .unwrap();
        assert_eq!(batchlog.entry_count(), 1);

        // Run one replay scan.
        BatchlogReplayTask::run_once(&storage).unwrap();

        // Entry should have been replayed and deleted.
        assert_eq!(batchlog.entry_count(), 0);

        // Mutation should be visible.
        let table_id = TableId::new("test_ks", "test_tbl");
        let result = storage.read(&table_id, &test_key()).unwrap();
        assert!(result.is_some());
    }

    #[tokio::test]
    async fn batchlog_replay_task_skips_fresh_entries() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());

        let batchlog = storage.batchlog().unwrap();
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;

        // Entry created just now -- should NOT be stale.
        batchlog
            .write_entry(BatchlogEntry {
                id: Uuid::new_v4(),
                created_at: now_ms,
                mutations: vec![],
                layouts: vec![],
            })
            .unwrap();

        BatchlogReplayTask::run_once(&storage).unwrap();

        // Entry should still be in the batchlog (not replayed).
        assert_eq!(batchlog.entry_count(), 1);
    }
}

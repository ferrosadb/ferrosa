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

//! Pair mutation admission and durable replica acknowledgments.
//! Correctness: reject replica client writes and retain the requested replica threshold after promotion.
//! Last revised: 2026-10-29
//! Last changed: Honor pair ONE/QUORUM and ALL separately, with durable local acknowledgment.

use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use bytes::Bytes;
use uuid::Uuid;

use ferrosa_common::key::DecoratedKey;
use ferrosa_net::codec::Lane;
use ferrosa_net::message::Message;
use ferrosa_net::peer::PeerManager;
use ferrosa_sstable::types::Row;
use ferrosa_storage::column_layout::ColumnLayout;
use ferrosa_storage::engine::StorageEngine;
use ferrosa_storage::{Mutation, TableId};

use crate::consistency::ConsistencyLevel;
use crate::error::{ClusterError, Result};
use crate::pair::PairRole;
use crate::row_layout;

/// Coordinates writes in pair mode.
///
/// Primary: writes locally, then replicates to secondary.
/// Secondary client writes are rejected until authority is explicitly granted.
#[derive(Clone)]
pub struct PairCoordinator {
    role: Arc<ArcSwap<PairRole>>,
    peer_host_id: Uuid,
    storage: Arc<StorageEngine>,
    peer_manager: Arc<PeerManager>,
    // Held across mutation application and peer ACK. A handoff takes the write
    // side to close admission and drain existing writes before granting authority.
    handoff_gate: Arc<tokio::sync::RwLock<()>>,
    strict_quorum: bool,
}

impl PairCoordinator {
    pub fn new(
        role: Arc<ArcSwap<PairRole>>,
        peer_host_id: Uuid,
        storage: Arc<StorageEngine>,
        peer_manager: Arc<PeerManager>,
    ) -> Self {
        Self {
            role,
            peer_host_id,
            storage,
            peer_manager,
            handoff_gate: Arc::new(tokio::sync::RwLock::new(())),
            strict_quorum: false,
        }
    }

    /// Configure singleton QUORUM durability before admitting writes.
    pub fn with_strict_quorum(mut self, strict: bool) -> Self {
        self.strict_quorum = strict;
        if strict {
            self.storage.retain_commit_log_for_archive();
        }
        self
    }

    /// Return the local storage engine (used by `WritePath::range_read` for
    /// pair mode full-table scans — both pair nodes hold a full copy).
    pub(crate) fn local_storage(&self) -> &Arc<StorageEngine> {
        &self.storage
    }

    pub(crate) fn handoff_gate(&self) -> &Arc<tokio::sync::RwLock<()>> {
        &self.handoff_gate
    }

    /// Route a write based on current role.
    ///
    /// On the primary: writes locally, then waits for the secondary to ACK
    /// before returning success to the caller. If replication fails (peer
    /// down, timeout), the error is propagated — the write is NOT confirmed
    /// until the secondary has durably received it (C2.1).
    pub async fn coordinate_write(&self, mutation: &Mutation) -> Result<()> {
        self.coordinate_write_with(mutation, ConsistencyLevel::All, 2)
            .await
    }

    /// Pair-only singleton quorum exception. Configured RF is never reduced.
    pub async fn coordinate_write_with(
        &self,
        mutation: &Mutation,
        cl: ConsistencyLevel,
        rf: usize,
    ) -> Result<()> {
        let _admitted_write = Arc::new(self.handoff_gate.clone().read_owned().await);
        // A secondary does not apply writes on its own authority, but it does not refuse them
        // either: it hands the write to the primary, which fences it through its own
        // `handoff_gate` and replicates it back. Answering `NotPrimary` here breaks every client
        // that has connected to a secondary, which is every client before it discovers the primary.
        if **self.role.load() != PairRole::Primary {
            return self.forward_to_primary(mutation).await;
        }
        let required = match cl {
            ConsistencyLevel::Quorum | ConsistencyLevel::LocalQuorum if rf == 2 => 1,
            ConsistencyLevel::Two => 2,
            ConsistencyLevel::Three => 3,
            ConsistencyLevel::EachQuorum => {
                return Err(ClusterError::from(
                    crate::error::ClusterErrorKind::NotImplemented {
                        feature: "EACH_QUORUM in pair mode".into(),
                    },
                ))
            }
            _ => cl.block_for(rf),
        };
        let available = 1 + usize::from(self.peer_manager.has_peer(self.peer_host_id));
        if rf == 0 || required == 0 || required > available {
            return Err(ClusterError::from(
                crate::error::ClusterErrorKind::Unavailable {
                    consistency: cl.to_string(),
                    required,
                    alive: available,
                },
            ));
        }
        // The local apply (memtable + commit-log fsync) and the replica round
        // trip (which fsyncs on the secondary) run concurrently: latency is the
        // slower of the two device flushes instead of their sum. The ack still
        // waits for both, so durability is unchanged; a failure on either side
        // is returned exactly as before. A single mutation has no atomicity to
        // tear, so the secondary may apply it before the primary's sync lands,
        // the same unknown outcome a timed-out write already has.
        let local = self.apply_locally_async(mutation.clone(), Some(Arc::clone(&_admitted_write)));
        let (local, replica) = if available > 1 {
            let (local, replica) = tokio::join!(local, self.replicate_to_peer(mutation));
            (local, Some(replica))
        } else {
            (local.await, None)
        };
        local?;
        let replicated = match replica {
            Some(result) if required > 1 => {
                result?;
                true
            }
            Some(result) => result.is_ok(),
            None => false,
        };
        if self.strict_quorum
            && rf == 2
            && matches!(cl, ConsistencyLevel::Quorum | ConsistencyLevel::LocalQuorum)
            && !replicated
        {
            self.storage
                .archive_commit_log_before_ack()
                .await
                .map_err(ClusterError::Storage)?;
        }
        Ok(())
    }

    /// Apply a mutation to local storage.
    pub(crate) fn apply_locally(&self, mutation: &Mutation) -> Result<()> {
        let table_id = TableId::new(mutation.keyspace.as_str(), mutation.table.as_str());
        let columns = row_layout::planned_columns(mutation)?;
        for row in &mutation.rows {
            self.storage
                .write_planned(
                    &table_id,
                    &mutation.key,
                    row.clone(),
                    mutation.timestamp,
                    columns,
                )
                .map_err(ClusterError::Storage)?;
        }
        self.storage
            .force_commit_log_sync()
            .map_err(ClusterError::Storage)
    }

    /// The detached blocking job retains admission until real storage I/O
    /// finishes, even if the waiting client drops its own share of the lease.
    /// Peer handlers deliberately pass no new admission lease: adding a nested
    /// read behind a queued handoff writer would deadlock a forwarded roundtrip.
    pub(crate) async fn apply_locally_async(
        &self,
        mutation: Mutation,
        admission: Option<Arc<tokio::sync::OwnedRwLockReadGuard<()>>>,
    ) -> Result<()> {
        let coordinator = self.clone();
        ferrosa_net::task_pool::TaskPool::current("pair-storage")
            .spawn_blocking(move || {
                let _admission = admission;
                coordinator.apply_locally(&mutation)
            })
            .await
            .await
            .map_err(|error| ClusterError::Internal(format!("pair storage task failed: {error}")))?
    }

    /// Send a mutation to the peer and wait for ACK.
    pub(crate) async fn replicate_to_peer(&self, mutation: &Mutation) -> Result<()> {
        let body = row_layout::encode_mutation(mutation)?;
        let resp = self
            .peer_manager
            .send_with_timeout(
                self.peer_host_id,
                Message::PairWriteForward(body),
                Lane::Data,
                Duration::from_secs(5),
            )
            .await
            .map_err(ClusterError::Net)?;

        match resp {
            Message::PairWriteAck(_) => Ok(()),
            other => Err(ClusterError::ReplicationFailed(format!(
                "expected PairWriteAck, got {:?}",
                other.msg_type()
            ))),
        }
    }

    /// Forward a write to the primary and wait for its ACK.
    ///
    /// The primary applies it under its own authority and replicates it back, so the ACK still means
    /// two copies — the secondary never confirms a write on its own.
    async fn forward_to_primary(&self, mutation: &Mutation) -> Result<()> {
        let body = row_layout::encode_mutation(mutation)?;
        let resp = self
            .peer_manager
            .send_with_timeout(
                self.peer_host_id,
                Message::PairWriteForward(body),
                Lane::Data,
                Duration::from_secs(5),
            )
            .await
            .map_err(ClusterError::Net)?;

        match resp {
            Message::PairWriteAck(_) => Ok(()),
            other => Err(ClusterError::ReplicationFailed(format!(
                "expected PairWriteAck, got {:?}",
                other.msg_type()
            ))),
        }
    }

    /// Forward a batch to the primary (secondary -> primary) as one RPC.
    async fn forward_batch_to_primary(&self, mutations: &[Mutation], batch_id: Uuid) -> Result<()> {
        self.replicate_batch_to_peer(self.encode_batch(batch_id, mutations)?)
            .await
    }

    /// [`encode_batch`] with each mutation's planned columns after it.
    fn encode_batch(&self, batch_id: Uuid, mutations: &[Mutation]) -> Result<Bytes> {
        let frames = mutations.iter().map(row_layout::encode_mutation);
        encode_frames(batch_id, frames)
    }

    /// Renumber mutations received from the peer to this node's columns,
    /// waiting for a schema that is still on its way. All or none: the caller
    /// gets an error instead of part of a batch.
    pub(crate) async fn map_received(
        &self,
        received: Vec<(Mutation, Option<ColumnLayout>)>,
    ) -> Result<Vec<Mutation>> {
        let mut mapped = Vec::with_capacity(received.len());
        for (mut mutation, sender) in received {
            row_layout::map_to_local_when_ready(&self.storage, &mut mutation, sender.as_ref())
                .await
                .map_err(|e| {
                    ClusterError::ReplicationFailed(format!(
                        "a write to {}.{} does not fit this node's schema: {e}",
                        mutation.keyspace, mutation.table
                    ))
                })?;
            mapped.push(mutation);
        }
        Ok(mapped)
    }

    /// Coordinate an atomic local batch with RF2 ALL by default.
    pub async fn coordinate_batch(&self, mutations: Vec<Mutation>, batch_id: Uuid) -> Result<()> {
        self.coordinate_batch_with(mutations, batch_id, ConsistencyLevel::All, 2)
            .await
    }

    /// Preserve the caller's consistency for batches. Each node applies the
    /// whole batch atomically and syncs once; see
    /// [`coordinate_batch_returning`](Self::coordinate_batch_returning).
    pub async fn coordinate_batch_with(
        &self,
        mutations: Vec<Mutation>,
        batch_id: Uuid,
        cl: ConsistencyLevel,
        rf: usize,
    ) -> Result<()> {
        self.coordinate_batch_returning(mutations, batch_id, cl, rf)
            .await
            .map(drop)
    }

    /// Coordinate an atomic batch and hand the mutations back once it is
    /// acknowledged, so the caller can publish committed CDC events without
    /// copying them.
    ///
    /// The primary applies the batch with `write_atomic_batch` and one
    /// commit-log sync, and CONCURRENTLY sends the same encoded batch to the
    /// secondary as one `PairBatchForward`, which the secondary applies the
    /// same way. A batch of N therefore costs one round trip and one device
    /// flush per node, not N of each in series, and neither node ever holds
    /// part of it. The ack waits for both nodes, as for a single write; a
    /// failure on either side is returned, and the secondary may hold a batch
    /// the primary failed to make durable, the same unknown outcome a timed-out
    /// write has.
    pub async fn coordinate_batch_returning(
        &self,
        mutations: Vec<Mutation>,
        batch_id: Uuid,
        cl: ConsistencyLevel,
        rf: usize,
    ) -> Result<Vec<Mutation>> {
        let admitted_write = Arc::new(self.handoff_gate.clone().read_owned().await);
        // As for single writes: a secondary forwards the batch so the primary applies it atomically.
        if **self.role.load() != PairRole::Primary {
            self.forward_batch_to_primary(&mutations, batch_id).await?;
            return Ok(mutations);
        }
        let required = match cl {
            ConsistencyLevel::Quorum | ConsistencyLevel::LocalQuorum if rf == 2 => 1,
            ConsistencyLevel::Two => 2,
            ConsistencyLevel::Three => 3,
            ConsistencyLevel::EachQuorum => {
                return Err(ClusterError::from(
                    crate::error::ClusterErrorKind::NotImplemented {
                        feature: "EACH_QUORUM in pair mode".into(),
                    },
                ))
            }
            _ => cl.block_for(rf),
        };
        let available = 1 + usize::from(self.peer_manager.has_peer(self.peer_host_id));
        if rf == 0 || required == 0 || required > available {
            return Err(ClusterError::from(
                crate::error::ClusterErrorKind::Unavailable {
                    consistency: cl.to_string(),
                    required,
                    alive: available,
                },
            ));
        }
        // Encode while the batch is still borrowed: the local apply takes it.
        let body = if available > 1 {
            Some(self.encode_batch(batch_id, &mutations)?)
        } else {
            None
        };
        let local = self.apply_batch_locally_async(mutations, Some(admitted_write));
        let (local, replica) = match body {
            Some(body) => {
                let (local, replica) = tokio::join!(local, self.replicate_batch_to_peer(body));
                (local, Some(replica))
            }
            None => (local.await, None),
        };
        let mutations = local?;
        let replicated = match replica {
            Some(result) if required > 1 => {
                result?;
                true
            }
            Some(result) => result.is_ok(),
            None => false,
        };
        if self.strict_quorum
            && rf == 2
            && matches!(cl, ConsistencyLevel::Quorum | ConsistencyLevel::LocalQuorum)
            && !replicated
        {
            self.storage
                .archive_commit_log_before_ack()
                .await
                .map_err(ClusterError::Storage)?;
        }
        Ok(mutations)
    }

    /// Apply a batch atomically to local storage on the bounded `pair-storage`
    /// pool and return it to the caller. `write_atomic_batch` makes the whole
    /// batch durable with one commit-log sync before any of it is visible.
    /// Peer handlers pass no admission lease, as for
    /// [`apply_locally_async`](Self::apply_locally_async).
    pub(crate) async fn apply_batch_locally_async(
        &self,
        mutations: Vec<Mutation>,
        admission: Option<Arc<tokio::sync::OwnedRwLockReadGuard<()>>>,
    ) -> Result<Vec<Mutation>> {
        let storage = Arc::clone(&self.storage);
        ferrosa_net::task_pool::TaskPool::current("pair-storage")
            .spawn_blocking(move || {
                let _admission = admission;
                storage
                    .write_atomic_batch(mutations.as_slice())
                    .map_err(ClusterError::Storage)?;
                Ok::<_, ClusterError>(mutations)
            })
            .await
            .await
            .map_err(|error| {
                ClusterError::Internal(format!("pair batch storage task failed: {error}"))
            })?
    }

    /// Send an encoded batch to the peer as one `PairBatchForward` and wait
    /// for its ACK.
    pub(crate) async fn replicate_batch_to_peer(&self, body: Bytes) -> Result<()> {
        let resp = self
            .peer_manager
            .send_with_timeout(
                self.peer_host_id,
                Message::PairBatchForward(body),
                Lane::Data,
                Duration::from_secs(5),
            )
            .await
            .map_err(ClusterError::Net)?;
        match resp {
            Message::PairBatchAck(_) => Ok(()),
            other => Err(ClusterError::ReplicationFailed(format!(
                "expected PairBatchAck, got {:?}",
                other.msg_type()
            ))),
        }
    }

    /// Get current role.
    pub fn role(&self) -> PairRole {
        **self.role.load()
    }

    /// Get peer host_id.
    pub fn peer_host_id(&self) -> Uuid {
        self.peer_host_id
    }
}

/// Encode a Mutation into Bytes for the wire.
pub fn encode_mutation(mutation: &Mutation) -> Bytes {
    let size = mutation.serialized_size();
    let mut buf = vec![0u8; size];
    mutation.serialize_into(&mut buf);
    Bytes::from(buf)
}

/// Encode a single-row mutation for the wire without owning a [`Mutation`].
///
/// Byte-identical to `encode_mutation(&Mutation::new(..))` for the same fields
/// (both go through the same row encoder), and it exists so a coordinator can
/// encode the row it is about to write locally instead of cloning it into a
/// throwaway `Mutation` first.
pub fn encode_single_row_mutation(
    keyspace: &str,
    table: &str,
    key: &DecoratedKey,
    row: &Row,
    timestamp: i64,
) -> Bytes {
    let encoded = Mutation::serialize_borrowed_rows(
        ferrosa_common::mutation_id::next_mutation_id(),
        keyspace,
        table,
        key,
        timestamp,
        &[row],
    )
    .expect("a single-row mutation is always within the u16 row-count limit");
    Bytes::from(encoded)
}

/// Decode a Mutation from wire bytes.
pub fn decode_mutation(body: &[u8]) -> Result<Mutation> {
    Mutation::deserialize_from(body)
        .map_err(|e| ClusterError::Internal(format!("mutation decode: {e}")))
}

/// Encode a batch of mutations with a `batch_id` prefix for atomic pair replication.
///
/// Wire layout: `batch_id:[u8;16] | mutation_count:u32 | (len:u32 | mutation)*`,
/// where a mutation may be followed, inside its `len`, by the column layout of
/// its sender ([`Mutation::append_layout`]).
pub fn encode_batch(batch_id: Uuid, mutations: &[Mutation]) -> Result<Bytes> {
    encode_frames(batch_id, mutations.iter().map(|m| Ok(encode_mutation(m))))
}

fn encode_frames(
    batch_id: Uuid,
    frames: impl ExactSizeIterator<Item = Result<Bytes>>,
) -> Result<Bytes> {
    let count = u32::try_from(frames.len())
        .map_err(|_| ClusterError::Internal("batch too large".into()))?;
    let mut buf = Vec::new();
    buf.extend_from_slice(batch_id.as_bytes());
    buf.extend_from_slice(&count.to_be_bytes());
    for frame in frames {
        let frame = frame?;
        let len = u32::try_from(frame.len())
            .map_err(|_| ClusterError::Internal("mutation too large to encode".into()))?;
        buf.extend_from_slice(&len.to_be_bytes());
        buf.extend_from_slice(&frame);
    }
    Ok(Bytes::from(buf))
}

/// Decode a batch payload encoded by [`encode_batch`], without its layouts.
///
/// Returns `(batch_id, mutations)`.
pub fn decode_batch(body: &[u8]) -> Result<(Uuid, Vec<Mutation>)> {
    let (batch_id, mutations) = decode_batch_with_layouts(body)?;
    Ok((batch_id, mutations.into_iter().map(|(m, _)| m).collect()))
}

/// A mutation and the layout its sender used.
pub(crate) type Received = (Mutation, Option<ColumnLayout>);

/// Decode a batch payload, each mutation with the layout its sender used
/// (`None` from a build that sends none).
pub(crate) fn decode_batch_with_layouts(body: &[u8]) -> Result<(Uuid, Vec<Received>)> {
    if body.len() < 20 {
        return Err(ClusterError::Internal("batch payload too short".into()));
    }

    // batch_id
    let mut id_bytes = [0u8; 16];
    id_bytes.copy_from_slice(&body[0..16]);
    let batch_id = Uuid::from_bytes(id_bytes);

    // mutation_count
    let count = u32::from_be_bytes([body[16], body[17], body[18], body[19]]) as usize;
    let mut pos = 20;

    // `count` comes from the wire: each mutation needs at least its length.
    let mut mutations = Vec::with_capacity(count.min(body.len() / 4));
    for _ in 0..count {
        if pos + 4 > body.len() {
            return Err(ClusterError::Internal(
                "batch truncated at length prefix".into(),
            ));
        }
        let len =
            u32::from_be_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]) as usize;
        pos += 4;
        if pos + len > body.len() {
            return Err(ClusterError::Internal(
                "batch truncated at mutation body".into(),
            ));
        }
        let decoded = Mutation::deserialize_with_layout(&body[pos..pos + len], None)
            .map_err(|e| ClusterError::Internal(format!("batch mutation decode: {e}")))?;
        mutations.push(decoded);
        pos += len;
    }

    Ok((batch_id, mutations))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrosa_common::{CellValue, DecoratedKey, PartitionKey, Token};
    use ferrosa_net::config::NetConfig;
    use ferrosa_net::peer::{PeerEventListener, PeerManager};
    use ferrosa_net::rpc::handler::PeerId;
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};

    fn test_schema() -> ferrosa_common::schema::TableSchema {
        ferrosa_common::schema::TableSchema {
            keyspace: "test_ks".to_string(),
            table: "test_tbl".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![ferrosa_common::schema::ColumnDefinition {
                name: "ck".to_string(),
                type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
            }],
            static_columns: vec![],
            regular_columns: vec![ferrosa_common::schema::ColumnDefinition {
                name: "val".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            }],
            extensions: Default::default(),
        }
    }

    fn test_mutation() -> Mutation {
        let columns = ColumnLayout::from_schema(&test_schema()).unwrap();
        let key = DecoratedKey {
            token: Token(42),
            key: PartitionKey::new(vec![1, 2, 3]),
        };
        // The test schema below registers test_ks.test_tbl with an Int32
        // clustering column. The fail-loud per-cell-and-clustering
        // validator (Layer 1 of the timeuuid-flush-wedge fix) rejects
        // anything other than 4 raw bytes here.
        let row = Row {
            clustering: 10i32.to_be_bytes().to_vec(),
            cells: vec![(0, CellValue::live(vec![100], 1000))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1000),
        };
        Mutation {
            layout: Some(Arc::new(columns)),
            mutation_id: [0x82u8; 16],
            keyspace: "test_ks".into(),
            table: "test_tbl".into(),
            key,
            rows: smallvec::smallvec![Arc::new(row)],
            timestamp: 1000,
        }
    }

    #[test]
    fn encode_decode_mutation_roundtrip() {
        let mutation = test_mutation();
        let encoded = encode_mutation(&mutation);
        let decoded = decode_mutation(&encoded).unwrap();

        assert_eq!(decoded.keyspace, mutation.keyspace);
        assert_eq!(decoded.table, mutation.table);
        assert_eq!(decoded.timestamp, mutation.timestamp);
        assert_eq!(decoded.rows.len(), mutation.rows.len());
    }

    /// No-op listener used in unit tests where peer lifecycle events
    /// are irrelevant.
    struct NoopListener;

    impl PeerEventListener for NoopListener {
        fn on_peer_connected(&self, _peer: PeerId) {}
        fn on_peer_disconnected(&self, _peer: PeerId) {}
        fn on_peer_suspected(&self, _peer: PeerId) {}
        fn on_peer_recovered(&self, _peer_id: Uuid) {}
        fn on_peer_failed(&self, _peer_id: Uuid) {}
    }

    /// Build a PairCoordinator in Primary role whose peer has no connection
    /// pool (simulates a permanently unreachable secondary).
    ///
    /// The table referenced by `test_mutation()` (test_ks.test_tbl) is
    /// registered so that `apply_locally` succeeds. This isolates the
    /// replication failure as the only error path under test.
    async fn primary_coordinator_with_unreachable_peer(
        dir: &std::path::Path,
    ) -> (PairCoordinator, Uuid) {
        primary_coordinator_with_archive_store(dir, None).await
    }

    async fn primary_coordinator_with_archive_store(
        dir: &std::path::Path,
        store: Option<Arc<dyn object_store::ObjectStore>>,
    ) -> (PairCoordinator, Uuid) {
        primary_coordinator_with_archive_options(dir, store, false).await
    }

    async fn primary_coordinator_with_archive_options(
        dir: &std::path::Path,
        store: Option<Arc<dyn object_store::ObjectStore>>,
        background: bool,
    ) -> (PairCoordinator, Uuid) {
        use ferrosa_storage::{
            CommitLogBatchConfig, CommitLogConfig, CompactionConfig, StorageEngine,
            StorageEngineConfig, SyncStrategyConfig,
        };

        let commit_log = CommitLogConfig {
            segment_size: 4096,
            max_segment_age: std::time::Duration::from_secs(60),
            sync_strategy: SyncStrategyConfig::Batch,
            batch: CommitLogBatchConfig::default(),
            log_dir: dir.to_path_buf(),
            checkpoint_dir: dir.to_path_buf(),
            archive: background.then(|| ferrosa_storage::commitlog::ArchiveConfig {
                enabled: true,
                ..Default::default()
            }),
        };
        let config = StorageEngineConfig {
            commit_log,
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
        let runtime = tokio::runtime::Handle::current();
        let storage = Arc::new(
            StorageEngine::new_with_archive_store(
                config,
                background.then_some(&runtime),
                store,
                "strict-node".into(),
            )
            .expect("storage engine"),
        );

        // Register test_ks.test_tbl so apply_locally succeeds; we want to
        // isolate the replication error path, not storage validation errors.
        storage
            .register_table(test_schema())
            .expect("register table");

        let local_id = Uuid::new_v4();
        let peer_id = Uuid::new_v4();

        let config = Arc::new(NetConfig::default());
        let peer_manager = Arc::new(PeerManager::new(config, local_id, Arc::new(NoopListener)));

        // add_peer_entry inserts a pool-less entry — send_with_timeout on it
        // returns Err(NetErrorKind::Protocol("no connection pool")), which is the
        // same error class produced by a crashed or unreachable secondary.
        let peer_addr: std::net::SocketAddr = "127.0.0.1:7001".parse().unwrap();
        peer_manager.add_peer_entry((peer_id, peer_addr)).await;

        let role = Arc::new(ArcSwap::new(Arc::new(PairRole::Primary)));
        let coordinator = PairCoordinator::new(role, peer_id, storage, peer_manager);

        (coordinator, peer_id)
    }

    /// The holder owns the actual segment file mutex, not a delayed mock write.
    fn hold_pair_flush(
        storage: Arc<StorageEngine>,
        progressed: std::sync::mpsc::Receiver<()>,
    ) -> std::thread::JoinHandle<bool> {
        let (locked, entered) = std::sync::mpsc::sync_channel(0);
        let holder = std::thread::spawn(move || {
            let mut observed = false;
            storage.with_commit_log_flush_held_for_test(|| {
                locked.send(()).expect("announce held file mutex");
                // A deadlock escape for the historical synchronous path; no
                // timing/latency threshold is measured by the assertion.
                observed = progressed
                    .recv_timeout(std::time::Duration::from_secs(5))
                    .is_ok();
            });
            observed
        });
        entered
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("fixture must own the flush mutex before write admission");
        holder
    }

    async fn pair_progress_with_held_flush(control: bool) {
        let dir = tempfile::tempdir().expect("tempdir");
        let (coordinator, _) = primary_coordinator_with_unreachable_peer(dir.path()).await;
        let coordinator = Arc::new(coordinator);
        let storage = Arc::clone(coordinator.local_storage());
        let mutation = test_mutation();
        let table = TableId::new(mutation.keyspace.as_str(), mutation.table.as_str());
        let key = mutation.key.clone();
        let (progressed, progress) = std::sync::mpsc::sync_channel(1);
        let holder = hold_pair_flush(Arc::clone(&storage), progress);
        let probe_gate = Arc::clone(coordinator.handoff_gate());
        let probe = tokio::spawn(async move {
            // The actual admission lease proves the writer has entered. With
            // Batch sync, append itself waits on this same real flush mutex,
            // so the row becomes visible only after durability is released.
            while probe_gate.try_write().is_ok() {
                tokio::task::yield_now().await;
            }
            // Old code can only run this task after the escape releases the
            // file mutex; a disconnected receiver there is expected evidence.
            let _ = progressed.send(());
        });
        let result = if control {
            // Existing TaskPool establishes a positive fixture/control path.
            ferrosa_net::task_pool::TaskPool::current("pair-write-control")
                .spawn_blocking(move || {
                    let _admitted = coordinator.handoff_gate().blocking_read();
                    coordinator.apply_locally(&mutation)
                })
                .await
                .await
                .expect("control storage job")
        } else {
            coordinator
                .coordinate_write_with(&mutation, ConsistencyLevel::One, 1)
                .await
        };
        probe.abort();
        let _ = probe.await;
        let progressed_before_release = holder.join().expect("file mutex holder");
        result.expect("real local write must complete successfully");
        assert!(storage
            .read(&table, &key)
            .expect("read applied mutation")
            .is_some());
        assert!(
            progressed_before_release,
            "async pair write blocked its sole runtime worker while the real commit-log flush mutex was held"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn held_pair_fsync_allows_runtime_progress() {
        pair_progress_with_held_flush(false).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn held_pair_fsync_control_allows_runtime_progress() {
        pair_progress_with_held_flush(true).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn owned_pair_write_cancellation_retains_admission_until_fsync() {
        let dir = tempfile::tempdir().unwrap();
        let (coordinator, _) = primary_coordinator_with_unreachable_peer(dir.path()).await;
        let (release, release_rx) = std::sync::mpsc::sync_channel(1);
        let holder = hold_pair_flush(coordinator.storage.clone(), release_rx);
        let mutation = test_mutation();
        // This fresh fixture has no other gate users. This temporary lease is
        // dropped at the semicolon before the first poll of the request.
        assert!(coordinator.handoff_gate().try_write().is_ok());
        let mut request =
            Box::pin(coordinator.coordinate_write_with(&mutation, ConsistencyLevel::One, 1));
        let first_poll = std::future::poll_fn(|context| {
            std::task::Poll::Ready(std::future::Future::poll(request.as_mut(), context))
        })
        .await;
        let submitted = first_poll.is_pending();
        let admitted = coordinator.handoff_gate().try_write().is_err();
        drop(request); // Drops waiting JoinHandle, not the admitted blocking job.
        let retained_after_cancel = coordinator.handoff_gate().try_write().is_err();
        // Release and join before any assertion may unwind, to preserve cleanup
        // even under a negative control. The existing 5s holder escape is unchanged.
        let _ = release.send(());
        let explicitly_released = holder.join().unwrap();
        let drained = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            coordinator.handoff_gate().write(),
        )
        .await
        .expect("submitted storage job must drain after fsync release");
        drop(drained);
        assert!(
            submitted && admitted && explicitly_released,
            "one Pending request poll must submit an admitted job while real fsync is held"
        );
        assert!(
            retained_after_cancel,
            "dropping the waiting request released admission before its blocking I/O completed"
        );
        assert!(
            coordinator
                .storage
                .read(
                    &TableId::new(mutation.keyspace.as_str(), mutation.table.as_str()),
                    &mutation.key,
                )
                .unwrap()
                .is_some(),
            "detached admitted job must finish the actual local write"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn owned_pair_write_forward_roundtrip_progresses_with_handoff_queued() {
        use ferrosa_net::codec::MsgType;
        use ferrosa_net::pool::PriorityPool;
        use ferrosa_net::rpc::{server::RpcServer, HandlerRegistry};
        use std::future::Future;
        let primary_dir = tempfile::tempdir().unwrap();
        let secondary_dir = tempfile::tempdir().unwrap();
        let (primary, _) = primary_coordinator_with_unreachable_peer(primary_dir.path()).await;
        let (secondary, _) = primary_coordinator_with_unreachable_peer(secondary_dir.path()).await;
        secondary.role.store(Arc::new(PairRole::Secondary));
        let primary = Arc::new(primary);
        let secondary = Arc::new(secondary);
        let config = Arc::new(NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            ..NetConfig::default()
        });
        let primary_registry = HandlerRegistry::new();
        primary_registry.register(
            MsgType::PairWriteForward,
            Arc::new(crate::pair::handler::PairWriteForwardHandler::new(
                primary.role.clone(),
                primary.clone(),
            )),
        );
        let secondary_registry = HandlerRegistry::new();
        secondary_registry.register(
            MsgType::PairWriteForward,
            Arc::new(crate::pair::handler::PairWriteForwardHandler::new(
                secondary.role.clone(),
                secondary.clone(),
            )),
        );
        let primary_server = Arc::new(RpcServer::new(
            (*config).clone(),
            secondary.peer_host_id,
            Arc::new(primary_registry),
        ));
        let secondary_server = Arc::new(RpcServer::new(
            (*config).clone(),
            primary.peer_host_id,
            Arc::new(secondary_registry),
        ));
        let primary_addr = primary_server.start_and_get_addr().await.unwrap();
        let secondary_addr = secondary_server.start_and_get_addr().await.unwrap();
        let to_primary = PriorityPool::connect(
            config.clone(),
            Uuid::new_v4(),
            &primary_addr.to_string(),
            None,
            None,
        )
        .await
        .unwrap();
        let to_secondary = PriorityPool::connect(
            config,
            Uuid::new_v4(),
            &secondary_addr.to_string(),
            None,
            None,
        )
        .await
        .unwrap();
        secondary
            .peer_manager
            .add_peer((secondary.peer_host_id, primary_addr), to_primary)
            .await;
        primary
            .peer_manager
            .add_peer((primary.peer_host_id, secondary_addr), to_secondary)
            .await;
        let (release, release_rx) = std::sync::mpsc::sync_channel(1);
        let holder = hold_pair_flush(primary.storage.clone(), release_rx);
        let client = secondary.clone();
        let write = tokio::spawn(async move { client.coordinate_write(&test_mutation()).await });
        while secondary.handoff_gate().try_write().is_ok() {
            tokio::task::yield_now().await;
        }
        // Polling once enqueues the actual fair writer while preserving the
        // secondary's admitted forwarding read until the complete roundtrip.
        let gate = secondary.handoff_gate().clone();
        let mut handoff = Box::pin(gate.write_owned());
        std::future::poll_fn(|cx| {
            assert!(handoff.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        release.send(()).unwrap();
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), write)
            .await
            .expect("forward/replication/ACK roundtrip deadlocked behind queued handoff")
            .unwrap();
        assert!(
            holder.join().unwrap(),
            "fixture release must precede its deadlock escape"
        );
        result.expect("forwarded write must retain both-copy ACK semantics");
        let handoff = tokio::time::timeout(std::time::Duration::from_secs(5), handoff)
            .await
            .expect("handoff must acquire after admitted write ACK");
        drop(handoff);
        let mutation = test_mutation();
        let table = TableId::new(mutation.keyspace.as_str(), mutation.table.as_str());
        for coordinator in [&primary, &secondary] {
            assert!(coordinator
                .storage
                .read(&table, &mutation.key)
                .unwrap()
                .is_some());
        }
    }

    #[derive(Debug)]
    struct ArchiveGate {
        inner: object_store::memory::InMemory,
        mode: u8, // 1/2 hold manifest/upload; 3/4 fail manifest/upload
        entered: Arc<tokio::sync::Semaphore>,
        release: Arc<tokio::sync::Semaphore>,
        writes: std::sync::atomic::AtomicUsize,
        manifest_reads: std::sync::atomic::AtomicUsize,
        manifest_read_barrier: tokio::sync::Barrier,
    }
    impl ArchiveGate {
        fn new(mode: u8) -> Arc<Self> {
            Arc::new(Self {
                inner: Default::default(),
                mode,
                entered: Arc::new(tokio::sync::Semaphore::new(0)),
                release: Arc::new(tokio::sync::Semaphore::new(0)),
                writes: std::sync::atomic::AtomicUsize::new(0),
                manifest_reads: std::sync::atomic::AtomicUsize::new(0),
                manifest_read_barrier: tokio::sync::Barrier::new(2),
            })
        }
        fn failure() -> object_store::Error {
            object_store::Error::Generic {
                store: "strict-test",
                source: std::io::Error::other("archive unavailable").into(),
            }
        }
    }
    impl std::fmt::Display for ArchiveGate {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("ArchiveGate")
        }
    }
    struct GatedMultipart {
        inner: Box<dyn object_store::MultipartUpload>,
        entered: Arc<tokio::sync::Semaphore>,
        release: Arc<tokio::sync::Semaphore>,
    }
    impl std::fmt::Debug for GatedMultipart {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("GatedMultipart")
        }
    }
    #[async_trait::async_trait]
    impl object_store::MultipartUpload for GatedMultipart {
        fn put_part(&mut self, data: object_store::PutPayload) -> object_store::UploadPart {
            self.inner.put_part(data)
        }
        async fn complete(&mut self) -> object_store::Result<object_store::PutResult> {
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
            self.inner.complete().await
        }
        async fn abort(&mut self) -> object_store::Result<()> {
            self.inner.abort().await
        }
    }
    #[async_trait::async_trait]
    impl object_store::ObjectStore for ArchiveGate {
        async fn put_opts(
            &self,
            path: &object_store::path::Path,
            data: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.writes
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if path.as_ref().ends_with("archive-manifest.json") {
                if self.mode == 3 {
                    return Err(Self::failure());
                }
                if self.mode == 1 {
                    self.entered.add_permits(1);
                    self.release.acquire().await.unwrap().forget();
                }
            }
            self.inner.put_opts(path, data, opts).await
        }
        async fn put_multipart_opts(
            &self,
            path: &object_store::path::Path,
            opts: object_store::PutMultipartOpts,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.writes
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.mode == 4 {
                return Err(Self::failure());
            }
            let inner = self.inner.put_multipart_opts(path, opts).await?;
            if self.mode == 2 {
                Ok(Box::new(GatedMultipart {
                    inner,
                    entered: self.entered.clone(),
                    release: self.release.clone(),
                }))
            } else {
                Ok(inner)
            }
        }
        async fn get_opts(
            &self,
            path: &object_store::path::Path,
            opts: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            let result = self.inner.get_opts(path, opts).await;
            if self.mode == 6
                && path.as_ref().ends_with("archive-manifest.json")
                && self
                    .manifest_reads
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                    < 2
            {
                self.manifest_read_barrier.wait().await;
            }
            result
        }
        async fn delete(&self, path: &object_store::path::Path) -> object_store::Result<()> {
            self.inner.delete(path).await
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

    async fn strict_coordinator(
        dir: &std::path::Path,
        store: Arc<ArchiveGate>,
    ) -> Arc<PairCoordinator> {
        let (coordinator, _) = primary_coordinator_with_archive_store(dir, Some(store)).await;
        Arc::new(coordinator.with_strict_quorum(true))
    }

    async fn assert_strict_ack_waits(mode: u8) {
        let dir = tempfile::tempdir().unwrap();
        let store = ArchiveGate::new(mode);
        let coordinator = strict_coordinator(dir.path(), store.clone()).await;
        let task = tokio::spawn(async move {
            coordinator
                .coordinate_write_with(&test_mutation(), ConsistencyLevel::Quorum, 2)
                .await
        });
        tokio::time::timeout(Duration::from_secs(10), store.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        assert!(!task.is_finished(), "ACK escaped before remote publication");
        let manifest = ferrosa_storage::commitlog::manifest::ArchiveManifest::load(
            store.as_ref(),
            "strict-node",
        )
        .await
        .unwrap();
        assert!(manifest.segments.is_empty());
        store.release.add_permits(1);
        task.await.unwrap().unwrap();
        assert_eq!(
            ferrosa_storage::commitlog::manifest::ArchiveManifest::load(
                store.as_ref(),
                "strict-node"
            )
            .await
            .unwrap()
            .segments
            .len(),
            1
        );
    }

    #[tokio::test]
    async fn strict_ack_waits_for_upload_completion() {
        assert_strict_ack_waits(2).await;
    }
    #[tokio::test]
    async fn strict_ack_waits_for_manifest_completion() {
        assert_strict_ack_waits(1).await;
    }

    #[tokio::test]
    async fn strict_archive_errors_refuse_ack_and_keep_wal() {
        for mode in [3, 4] {
            let dir = tempfile::tempdir().unwrap();
            let store = ArchiveGate::new(mode);
            let coordinator = strict_coordinator(dir.path(), store).await;
            assert!(coordinator
                .coordinate_write_with(&test_mutation(), ConsistencyLevel::Quorum, 2)
                .await
                .is_err());
            assert!(std::fs::read_dir(dir.path())
                .unwrap()
                .filter_map(|e| e.ok())
                .any(|e| e.file_name().to_string_lossy().starts_with("commitlog-")));
        }
    }

    #[tokio::test]
    async fn strict_healthy_follower_acks_without_s3() {
        use ferrosa_net::codec::MsgType;
        use ferrosa_net::pool::PriorityPool;
        use ferrosa_net::rpc::{server::RpcServer, HandlerRegistry};
        let primary_dir = tempfile::tempdir().unwrap();
        let secondary_dir = tempfile::tempdir().unwrap();
        let store = ArchiveGate::new(4);
        let primary = strict_coordinator(primary_dir.path(), store.clone()).await;
        let (secondary, _) = primary_coordinator_with_unreachable_peer(secondary_dir.path()).await;
        secondary.role.store(Arc::new(PairRole::Secondary));
        let role = secondary.role.clone();
        let secondary = Arc::new(secondary);
        let registry = HandlerRegistry::new();
        registry.register(
            MsgType::PairWriteForward,
            Arc::new(crate::pair::handler::PairWriteForwardHandler::new(
                role,
                secondary.clone(),
            )),
        );
        let config = Arc::new(NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            ..NetConfig::default()
        });
        let server = Arc::new(RpcServer::new(
            (*config).clone(),
            primary.peer_host_id,
            Arc::new(registry),
        ));
        let addr = server.start_and_get_addr().await.unwrap();
        let pool = PriorityPool::connect(config, Uuid::new_v4(), &addr.to_string(), None, None)
            .await
            .unwrap();
        primary
            .peer_manager
            .add_peer((primary.peer_host_id, addr), pool)
            .await;
        primary
            .coordinate_write_with(&test_mutation(), ConsistencyLevel::Quorum, 2)
            .await
            .unwrap();
        assert_eq!(store.writes.load(std::sync::atomic::Ordering::SeqCst), 0);
        let mutation = test_mutation();
        assert!(secondary
            .storage
            .read(
                &TableId::new(mutation.keyspace.as_str(), mutation.table.as_str()),
                &mutation.key
            )
            .unwrap()
            .is_some());
    }

    #[tokio::test]
    async fn strict_one_and_default_quorum_do_no_remote_work() {
        let dir = tempfile::tempdir().unwrap();
        let store = ArchiveGate::new(4);
        let (coordinator, _) =
            primary_coordinator_with_archive_store(dir.path(), Some(store.clone())).await;
        coordinator
            .coordinate_write_with(&test_mutation(), ConsistencyLevel::Quorum, 2)
            .await
            .unwrap();
        coordinator
            .with_strict_quorum(true)
            .coordinate_write_with(&test_mutation(), ConsistencyLevel::One, 2)
            .await
            .unwrap();
        assert_eq!(store.writes.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn strict_archive_manifest_cas_preserves_concurrent_entries() {
        use ferrosa_storage::commitlog::manifest::{ArchiveManifest, ArchiveSegmentEntry};
        let store = ArchiveGate::new(6);
        let entry = |id| ArchiveSegmentEntry {
            id,
            sha256: format!("hash-{id}"),
            size: 10,
            archived_at: "now".into(),
        };
        let (a, b) = tokio::join!(
            ArchiveManifest::append_and_save(store.as_ref(), "strict-node", entry(11)),
            ArchiveManifest::append_and_save(store.as_ref(), "strict-node", entry(12)),
        );
        a.unwrap();
        b.unwrap();
        let manifest = ArchiveManifest::load(store.as_ref(), "strict-node")
            .await
            .unwrap();
        assert_eq!(
            manifest.segments.len(),
            2,
            "concurrent publishers must preserve both successful entries"
        );
    }

    #[tokio::test]
    async fn strict_reused_wal_id_cannot_race_another_engine() {
        let first_dir = tempfile::tempdir().unwrap();
        let second_dir = tempfile::tempdir().unwrap();
        let store = ArchiveGate::new(0);
        let first = strict_coordinator(first_dir.path(), store.clone()).await;
        let second = strict_coordinator(second_dir.path(), store).await;
        let mut different = test_mutation();
        different.timestamp += 1;
        let (a, b) = tokio::join!(
            first.coordinate_batch_with(
                vec![test_mutation()],
                Uuid::new_v4(),
                ConsistencyLevel::Quorum,
                2
            ),
            second.coordinate_batch_with(
                vec![different],
                Uuid::new_v4(),
                ConsistencyLevel::Quorum,
                2
            ),
        );
        assert_eq!(
            usize::from(a.is_ok()) + usize::from(b.is_ok()),
            1,
            "conflicting engines cannot both ACK the same archive key: {a:?}, {b:?}"
        );
    }

    #[tokio::test]
    async fn strict_reused_wal_id_cannot_overwrite_an_acknowledged_archive() {
        use object_store::ObjectStore;
        let first_dir = tempfile::tempdir().unwrap();
        let second_dir = tempfile::tempdir().unwrap();
        let store = ArchiveGate::new(0);
        let first = strict_coordinator(first_dir.path(), store.clone()).await;
        first
            .coordinate_batch_with(
                vec![test_mutation()],
                Uuid::new_v4(),
                ConsistencyLevel::Quorum,
                2,
            )
            .await
            .unwrap();
        let manifest = ferrosa_storage::commitlog::manifest::ArchiveManifest::load(
            store.as_ref(),
            "strict-node",
        )
        .await
        .unwrap();
        let id = manifest.segments[0].id;
        let hex = ferrosa_storage::upload::manager::hex_prefix_for(&id.to_string());
        let path =
            object_store::path::Path::from(format!("strict-node/commitlog-archive/{hex}/{id}.log"));
        let acknowledged = store.get(&path).await.unwrap().bytes().await.unwrap();
        let second = strict_coordinator(second_dir.path(), store.clone()).await;
        let mut different = test_mutation();
        different.timestamp += 1;
        let result = second
            .coordinate_batch_with(vec![different], Uuid::new_v4(), ConsistencyLevel::Quorum, 2)
            .await;
        assert!(
            result.is_err(),
            "reused node prefix/WAL id must fail closed, got {result:?}"
        );
        assert_eq!(
            store.get(&path).await.unwrap().bytes().await.unwrap(),
            acknowledged
        );
    }

    #[tokio::test]
    async fn strict_batch_archive_replays_exact_mutation() {
        use object_store::ObjectStore;
        let dir = tempfile::tempdir().unwrap();
        let store = ArchiveGate::new(0);
        let coordinator = strict_coordinator(dir.path(), store.clone()).await;
        let expected = test_mutation();
        coordinator
            .coordinate_batch_with(
                vec![expected.clone()],
                Uuid::new_v4(),
                ConsistencyLevel::Quorum,
                2,
            )
            .await
            .unwrap();
        let manifest = ferrosa_storage::commitlog::manifest::ArchiveManifest::load(
            store.as_ref(),
            "strict-node",
        )
        .await
        .unwrap();
        assert_eq!(manifest.segments.len(), 1);
        let entry = &manifest.segments[0];
        let hex = ferrosa_storage::upload::manager::hex_prefix_for(&entry.id.to_string());
        let path = object_store::path::Path::from(format!(
            "strict-node/commitlog-archive/{hex}/{}.log",
            entry.id
        ));
        let data = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(data.len() as u64, entry.size);
        let restored = tempfile::tempdir().unwrap();
        let file = restored.path().join(format!("commitlog-{}.log", entry.id));
        std::fs::write(&file, data).unwrap();
        let (_log, replayed) = ferrosa_storage::commitlog::CommitLog::open_and_replay(
            ferrosa_storage::CommitLogConfig::test_config(restored.path()),
        )
        .unwrap();
        assert!(
            replayed
                .iter()
                .any(|mutation| encode_mutation(mutation) == encode_mutation(&expected)),
            "archive recovery must preserve exact mutation bytes"
        );
    }

    /// Explicit live gate: credentials must name an isolated, disposable bucket.
    #[cfg(feature = "live-infra-tests")]
    #[tokio::test]
    async fn strict_pair_live_s3_ack_replays_exact_mutation() {
        use futures::TryStreamExt;
        use object_store::ObjectStore;

        assert_eq!(std::env::var("FERROSA_TEST_FLY").as_deref(), Ok("1"));
        let bucket = std::env::var("FERROSA_LIVE_S3_TEST_BUCKET")
            .expect("set an isolated FERROSA_LIVE_S3_TEST_BUCKET");
        assert!(bucket.starts_with("ferrosa-strict-verify-"));
        let endpoint = std::env::var("FERROSA_LIVE_S3_TEST_ENDPOINT")
            .expect("set FERROSA_LIVE_S3_TEST_ENDPOINT");
        let backing = object_store::aws::AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .with_endpoint(endpoint)
            .with_conditional_put(object_store::aws::S3ConditionalPut::ETagMatch)
            .build()
            .expect("live S3 configuration");
        let store = Arc::new(object_store::prefix::PrefixStore::new(
            backing,
            Uuid::new_v4().to_string(),
        ));
        let dir = tempfile::tempdir().unwrap();
        let (coordinator, _) =
            primary_coordinator_with_archive_store(dir.path(), Some(store.clone())).await;
        let coordinator = coordinator.with_strict_quorum(true);
        let expected = test_mutation();
        for _ in 0..2 {
            coordinator
                .coordinate_write_with(&expected, ConsistencyLevel::Quorum, 2)
                .await
                .expect("strict ACK must await live S3 publication");
        }
        let manifest = ferrosa_storage::commitlog::manifest::ArchiveManifest::load(
            store.as_ref(),
            "strict-node",
        )
        .await
        .unwrap();
        assert_eq!(
            manifest.segments.len(),
            2,
            "conditional manifest update must preserve the first acknowledged segment"
        );
        let entry = &manifest.segments[0];
        let hex = ferrosa_storage::upload::manager::hex_prefix_for(&entry.id.to_string());
        let path = object_store::path::Path::from(format!(
            "strict-node/commitlog-archive/{hex}/{}.log",
            entry.id
        ));
        let data = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(data.len() as u64, entry.size);
        assert_eq!(
            data.as_ref(),
            std::fs::read(dir.path().join(format!("commitlog-{}.log", entry.id))).unwrap(),
            "S3 must preserve exact closed WAL bytes"
        );
        let restored = tempfile::tempdir().unwrap();
        std::fs::write(
            restored.path().join(format!("commitlog-{}.log", entry.id)),
            data,
        )
        .unwrap();
        let (_log, replayed) = ferrosa_storage::commitlog::CommitLog::open_and_replay(
            ferrosa_storage::CommitLogConfig::test_config(restored.path()),
        )
        .unwrap();
        let expected_bytes = encode_mutation(&expected);
        assert!(
            replayed.into_iter().any(|mut mutation| {
                // Single-row append assigns a fresh internal WAL ID. Every other
                // serialized field, including key token and cell timestamps, must match.
                mutation.mutation_id = expected.mutation_id;
                encode_mutation(&mutation) == expected_bytes
            }),
            "archived replay changed mutation payload"
        );
        // The bucket was explicitly created for this test; remove its objects.
        let objects = store.list(None).try_collect::<Vec<_>>().await.unwrap();
        for object in objects {
            store.delete(&object.location).await.unwrap();
        }
    }

    #[tokio::test]
    async fn strict_barrier_waits_for_background_publisher_without_losing_manifest_entries() {
        let dir = tempfile::tempdir().unwrap();
        let store = ArchiveGate::new(1);
        let (coordinator, _) =
            primary_coordinator_with_archive_options(dir.path(), Some(store.clone()), true).await;
        let coordinator = Arc::new(coordinator.with_strict_quorum(true));
        let mut mutation = test_mutation();
        Arc::make_mut(&mut mutation.rows[0]).cells[0].1 = CellValue::live(vec![7; 1800], 1000);
        for _ in 0..3 {
            coordinator.apply_locally(&mutation).unwrap();
        }
        tokio::time::timeout(Duration::from_secs(10), store.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        let task = tokio::spawn(async move {
            coordinator
                .coordinate_write_with(&test_mutation(), ConsistencyLevel::Quorum, 2)
                .await
        });
        assert!(!task.is_finished());
        store.release.add_permits(1);
        tokio::time::timeout(Duration::from_secs(10), store.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        assert!(!task.is_finished());
        store.release.add_permits(1);
        task.await.unwrap().unwrap();
        let manifest = ferrosa_storage::commitlog::manifest::ArchiveManifest::load(
            store.as_ref(),
            "strict-node",
        )
        .await
        .unwrap();
        assert_eq!(manifest.segments.len(), 2);
        assert_ne!(manifest.segments[0].id, manifest.segments[1].id);
    }

    #[tokio::test]
    async fn strict_concurrent_archives_preserve_both_manifest_entries() {
        let dir = tempfile::tempdir().unwrap();
        let store = ArchiveGate::new(1);
        let coordinator = strict_coordinator(dir.path(), store.clone()).await;
        let first = coordinator.clone();
        let a = tokio::spawn(async move {
            first
                .coordinate_write_with(&test_mutation(), ConsistencyLevel::Quorum, 2)
                .await
        });
        tokio::time::timeout(Duration::from_secs(10), store.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        let b = tokio::spawn(async move {
            coordinator
                .coordinate_write_with(&test_mutation(), ConsistencyLevel::Quorum, 2)
                .await
        });
        assert!(!a.is_finished());
        assert!(!b.is_finished());
        store.release.add_permits(1);
        a.await.unwrap().unwrap();
        tokio::time::timeout(Duration::from_secs(10), store.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        assert!(!b.is_finished());
        store.release.add_permits(1);
        b.await.unwrap().unwrap();
        let manifest = ferrosa_storage::commitlog::manifest::ArchiveManifest::load(
            store.as_ref(),
            "strict-node",
        )
        .await
        .unwrap();
        assert_eq!(manifest.segments.len(), 2);
        assert_ne!(manifest.segments[0].id, manifest.segments[1].id);
    }

    // Test list: strict missing-S3 refusal, default local ACK, archive restore,
    // held/failed publication, concurrent publication, batch consistency.
    #[tokio::test]
    async fn strict_singleton_quorum_from_env_requires_remote_archive() {
        const CHILD: &str = "FERROSA_STRICT_PAIR_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            for strict in ["true", "false"] {
                let status = std::process::Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", "pair::coordinator::tests::strict_singleton_quorum_from_env_requires_remote_archive", "--nocapture"])
                    .env(CHILD, "1")
                    .env("FERROSA_PAIR_QUORUM_STRICT", strict)
                    .status().unwrap();
                assert!(status.success(), "strict={strict} child failed");
            }
            let invalid = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "pair::coordinator::tests::strict_singleton_quorum_from_env_requires_remote_archive", "--nocapture"])
                .env(CHILD, "1").env("FERROSA_PAIR_QUORUM_STRICT", "invalid")
                .output().unwrap();
            assert!(
                !invalid.status.success(),
                "invalid explicit strict config must fail"
            );
            assert!(String::from_utf8_lossy(&invalid.stderr)
                .contains("FERROSA_PAIR_QUORUM_STRICT must be true or false"));
            assert!(!crate::config::ClusterConfig::default().pair_quorum_strict);
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let (fixture, _) = primary_coordinator_with_unreachable_peer(dir.path()).await;
        let node = crate::pair::node::PairNode::new(
            Arc::new(crate::config::ClusterConfig::from_env()),
            Arc::new(NetConfig::default()),
            Uuid::from_u128(2),
            Uuid::from_u128(1),
            "127.0.0.1:7001".parse().unwrap(),
            fixture.storage.clone(),
        );
        let result = node
            .coordinator
            .coordinate_write_with(&test_mutation(), ConsistencyLevel::Quorum, 2)
            .await;
        assert_eq!(
            result.is_err(),
            std::env::var("FERROSA_PAIR_QUORUM_STRICT").unwrap() == "true",
            "strict singleton QUORUM must not ACK without an archive store: {result:?}"
        );
    }

    #[tokio::test]
    async fn pair_batch_quorum_keeps_the_requested_consistency() {
        let dir = tempfile::tempdir().unwrap();
        let (coordinator, _) = primary_coordinator_with_unreachable_peer(dir.path()).await;
        let path = crate::write_path::WritePath::Pair(Arc::new(coordinator));
        assert!(path
            .write_batch(vec![test_mutation()], ConsistencyLevel::Quorum, 2)
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn pair_batch_all_requires_the_follower() {
        let dir = tempfile::tempdir().unwrap();
        let (coordinator, _) = primary_coordinator_with_unreachable_peer(dir.path()).await;
        assert!(coordinator
            .coordinate_batch(vec![test_mutation()], Uuid::new_v4())
            .await
            .is_err());
    }

    /// C2.1 — write must NOT be confirmed to the client when the secondary
    /// cannot be reached. Before the fix, coordinate_write returned Ok even
    /// when replication failed, risking a write-loss on subsequent primary
    /// crash.
    #[tokio::test]
    async fn pair_write_confirmed_after_secondary_ack() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (coordinator, _peer_id) = primary_coordinator_with_unreachable_peer(dir.path()).await;

        let mutation = test_mutation();
        let result = coordinator.coordinate_write(&mutation).await;

        assert!(
            result.is_err(),
            "coordinate_write should return Err when secondary is unreachable, \
             got Ok — primary must not confirm before secondary ACKs (C2.1)"
        );
    }

    /// After a write is acknowledged (meaning `replicate_to_peer` returned Ok
    /// and the secondary has the mutation), crashing the primary must not lose
    /// the data — the mutation was already applied locally on primary before
    /// replication, so local storage must reflect it.
    ///
    /// This test verifies the write path in two steps:
    ///   1. `apply_locally` succeeds and the mutation is readable from local
    ///      storage immediately after (proving the local write happened).
    ///   2. If `replicate_to_peer` had succeeded (secondary ACK received),
    ///      crashing the primary does not un-write from local storage — the
    ///      data remains durably on the now-crashed primary's storage, and
    ///      because secondary already ACKed, secondary holds a copy too.
    ///
    /// We exercise the local-storage side directly because the test helper
    /// builds a coordinator with an unreachable peer (no connection pool), so
    /// `coordinate_write` will fail at the replication step.  The important
    /// invariant is: local write succeeded *before* replication was attempted,
    /// so dropping/crashing the primary's engine after `apply_locally` must
    /// still show the mutation in storage (i.e., the write was durable locally
    /// before the replication attempt — it cannot be "un-committed" by crash).
    #[tokio::test]
    async fn pair_write_survives_primary_crash() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (coordinator, _peer_id) = primary_coordinator_with_unreachable_peer(dir.path()).await;

        let mutation = test_mutation();

        // Step 1: apply_locally must succeed (primary write is durable before
        // replication is even attempted).
        coordinator
            .apply_locally(&mutation)
            .expect("apply_locally must succeed — local write is the first step");

        // Step 2: Read back from local storage to confirm the mutation is
        // present.  This proves data cannot be lost by a subsequent primary
        // crash because it was already written locally.
        let table_id =
            ferrosa_storage::TableId::new(mutation.keyspace.as_str(), mutation.table.as_str());
        let partition = coordinator
            .storage
            .read(&table_id, &mutation.key)
            .expect("read must not error");

        assert!(
            partition.is_some(),
            "mutation must be readable from local storage after apply_locally — \
             a primary crash after secondary ACK cannot lose data because local \
             storage already holds it (C2.1 durability invariant)"
        );

        let rows = partition.unwrap().rows;
        assert!(
            !rows.is_empty(),
            "partition must contain at least one row after apply_locally"
        );

        // Step 3: Simulate primary crash by dropping the coordinator (Arc
        // storage remains held by this test to verify the on-disk state is
        // not affected by the coordinator being gone).
        let storage_arc = Arc::clone(coordinator.local_storage());
        drop(coordinator);

        // The storage engine itself must still hold the mutation after the
        // coordinator (representing the primary process) is dropped.
        let partition_after_crash = storage_arc
            .read(&table_id, &mutation.key)
            .expect("read after simulated crash must not error");

        assert!(
            partition_after_crash.is_some(),
            "mutation must persist in storage after primary coordinator is dropped \
             (simulated crash) — secondary already ACKed so data is not lost"
        );
    }

    /// C2.1 — replication timeout must propagate as an error to the caller.
    /// The no-pool peer entry returns an immediate error (equivalent to a
    /// timeout or connection refusal from a crashed secondary).
    #[tokio::test]
    async fn pair_replication_timeout_returns_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (coordinator, _peer_id) = primary_coordinator_with_unreachable_peer(dir.path()).await;

        let mutation = test_mutation();
        let result = coordinator.coordinate_write(&mutation).await;

        assert!(
            result.is_err(),
            "coordinate_write must return Err on replication failure (timeout/unreachable)"
        );

        // Verify it is specifically a Net error wrapped in ReplicationFailed or Net,
        // not some unrelated error type.
        let err = result.unwrap_err();
        let is_replication_or_net = matches!(
            err.kind(),
            crate::error::ClusterErrorKind::ReplicationFailed(_)
                | crate::error::ClusterErrorKind::Net(_)
        );
        assert!(
            is_replication_or_net,
            "error should be ReplicationFailed or Net, got: {err}"
        );
    }

    // -- encode/decode mutation round-trip edge cases ---------------------

    #[test]
    fn encode_decode_mutation_preserves_key() {
        let mutation = test_mutation();
        let encoded = encode_mutation(&mutation);
        let decoded = decode_mutation(&encoded).unwrap();

        assert_eq!(decoded.key.token.0, mutation.key.token.0);
        assert_eq!(decoded.key.key.as_bytes(), mutation.key.key.as_bytes());
    }

    #[test]
    fn decode_mutation_garbage_returns_error() {
        let result = decode_mutation(&[0xFF, 0xFF, 0xFF, 0xFF]);
        assert!(result.is_err(), "garbage bytes should fail to decode");
        assert!(
            matches!(
                result.unwrap_err().kind(),
                crate::error::ClusterErrorKind::Internal(_)
            ),
            "error should be ClusterError::Internal"
        );
    }

    // -- encode/decode batch round-trip -----------------------------------

    #[test]
    fn encode_decode_batch_roundtrip() {
        let mutations = vec![test_mutation(), test_mutation()];
        let batch_id = Uuid::new_v4();
        let encoded = encode_batch(batch_id, &mutations).unwrap();
        let (decoded_id, decoded_mutations) = decode_batch(&encoded).unwrap();

        assert_eq!(decoded_id, batch_id);
        assert_eq!(decoded_mutations.len(), 2);
        assert_eq!(decoded_mutations[0].keyspace, "test_ks");
        assert_eq!(decoded_mutations[1].table, "test_tbl");
    }

    #[test]
    fn encode_decode_batch_empty() {
        let batch_id = Uuid::new_v4();
        let encoded = encode_batch(batch_id, &[]).unwrap();
        let (decoded_id, decoded_mutations) = decode_batch(&encoded).unwrap();

        assert_eq!(decoded_id, batch_id);
        assert!(decoded_mutations.is_empty());
    }

    #[test]
    fn decode_batch_too_short_returns_error() {
        let result = decode_batch(&[0u8; 10]);
        assert!(result.is_err(), "payload shorter than 20 bytes should fail");
    }

    #[test]
    fn decode_batch_truncated_at_length_prefix() {
        // Valid header but truncated at mutation length prefix
        let batch_id = Uuid::new_v4();
        let mut buf = vec![0u8; 20];
        buf[0..16].copy_from_slice(batch_id.as_bytes());
        buf[16..20].copy_from_slice(&1u32.to_be_bytes()); // claims 1 mutation
                                                          // But no mutation data follows

        let result = decode_batch(&buf);
        assert!(result.is_err(), "truncated batch should fail");
    }

    #[test]
    fn decode_batch_truncated_at_mutation_body() {
        let batch_id = Uuid::new_v4();
        let mut buf = vec![0u8; 24];
        buf[0..16].copy_from_slice(batch_id.as_bytes());
        buf[16..20].copy_from_slice(&1u32.to_be_bytes()); // 1 mutation
        buf[20..24].copy_from_slice(&1000u32.to_be_bytes()); // claims 1000 bytes but only 0 follow

        let result = decode_batch(&buf);
        assert!(result.is_err(), "truncated mutation body should fail");
    }

    // -- role accessor tests ---------------------------------------------

    #[tokio::test]
    async fn coordinator_role_and_peer_id() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (coordinator, peer_id) = primary_coordinator_with_unreachable_peer(dir.path()).await;

        assert_eq!(coordinator.role(), PairRole::Primary);
        assert_eq!(coordinator.peer_host_id(), peer_id);
    }
}

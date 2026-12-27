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

//! Cluster coordinator -- fans out writes and reads to replicas
//! with tunable consistency level enforcement.

pub mod ann_metrics;
pub mod batch;
pub mod cl_routing;
mod dc_quorum;
pub mod fulltext_coverage;
pub mod fulltext_stream;
pub mod metrics;
mod post_quorum_drainer;
pub mod range_read_stream;
pub mod read;
pub mod stream_consumer;
pub mod stream_frame_router;
pub mod stream_producer;
pub mod stream_request_handler;
#[cfg(test)]
pub mod streaming_e2e_tests;
pub mod truncate;
pub mod write;

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

use arc_swap::ArcSwap;
use bytes::Bytes;

use ferrosa_net::message::Message;
use ferrosa_net::peer::PeerManager;
use ferrosa_net::rpc::handler::{PeerId, RpcHandler};
use ferrosa_net::stream_router::StreamRouter;
use ferrosa_storage::engine::StorageEngine;
use ferrosa_storage::TableId;

use crate::consistency::ConsistencyLevel;
use crate::coordinator::metrics::ReadRepairMetrics;
use crate::hints::HintStore;
use crate::raft::state_machine::RaftState;
use crate::ring::TokenRing;
use crate::row_layout;

/// Default maximum concurrent in-flight writes. Historically this fixed cap was
/// the primary guard against write load starving Raft heartbeat processing on a
/// shared runtime. Raft is now isolated at the source (dedicated OS thread via
/// `spawn_raft_lane_actor` + a `ferrosa_sched` consensus reservation), so this
/// cap is belt-and-suspenders — overridable via `FERROSA_WRITE_CONCURRENCY_LIMIT`
/// to investigate the real write ceiling and eventually scale with node
/// capacity (see the capacity-aware follow-up).
const DEFAULT_WRITE_CONCURRENCY_LIMIT: usize = 128;

/// Environment variable (bridged from `[cluster] write_concurrency_limit`) for
/// the client-write admission permits per coordinator.
pub const WRITE_CONCURRENCY_LIMIT_ENV: &str = "FERROSA_WRITE_CONCURRENCY_LIMIT";

/// Environment variable (bridged from `[cluster] post_quorum_drain_limit`) for
/// the drain permits per coordinator.
pub const POST_QUORUM_DRAIN_LIMIT_ENV: &str = "FERROSA_POST_QUORUM_DRAIN_LIMIT";

/// Default maximum writes per coordinator whose client was already answered
/// but whose remaining replicas are still being driven (t_7f337dc6). Each one
/// holds its encoded mutation and the pending replica futures, so this bounds
/// that memory; it is separate from client admission so a slow replica no
/// longer holds a client permit after the consistency level is met. When it
/// is full a drain keeps its client permit instead, which is the old,
/// backpressured behaviour, and `ferrosa_coordinator_post_quorum_drain_budget_exhausted_total`
/// counts it.
const DEFAULT_POST_QUORUM_DRAIN_LIMIT: usize = 4096;

/// Parse one positive permit count from an already-read env value. Absent is
/// the default; present but not a whole number of at least one is an error,
/// so a typo cannot leave a limit silently at its default. Pure, so it is
/// unit-testable without mutating the process environment.
pub(crate) fn parse_permit_limit(
    env_key: &str,
    env_val: Option<&str>,
    default: usize,
) -> Result<usize, String> {
    let Some(raw) = env_val else {
        return Ok(default);
    };
    match raw.trim().parse::<usize>() {
        Ok(n) if n >= 1 => Ok(n),
        _ => Err(format!(
            "{env_key} = {raw:?} is not a whole number of at least one"
        )),
    }
}

fn env_permit_limit(env_key: &str, default: usize) -> Result<usize, String> {
    match std::env::var(env_key) {
        Ok(raw) => parse_permit_limit(env_key, Some(&raw), default),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(std::env::VarError::NotUnicode(raw)) => {
            Err(format!("{env_key} = {raw:?} is not valid UTF-8"))
        }
    }
}

/// Check the coordinator's permit tunables in the environment. The node calls
/// this at startup, before any coordinator exists, and refuses to start on an
/// error.
pub fn validate_tunable_env() -> Result<(), String> {
    env_permit_limit(WRITE_CONCURRENCY_LIMIT_ENV, DEFAULT_WRITE_CONCURRENCY_LIMIT)?;
    env_permit_limit(POST_QUORUM_DRAIN_LIMIT_ENV, DEFAULT_POST_QUORUM_DRAIN_LIMIT)?;
    Ok(())
}

/// A malformed value is refused at startup by [`validate_tunable_env`]; one
/// set after that (an embedding test) fails loud here rather than running
/// with a limit nobody chose.
fn permit_limit_or_panic(env_key: &str, default: usize) -> usize {
    env_permit_limit(env_key, default).unwrap_or_else(|e| panic!("{e}"))
}
const STREAM_REQUEST_ID_EPOCH_BIT: u32 = 1 << 31;
const STREAM_REQUEST_ID_RANDOM_MASK: u32 = (1 << 30) - 1;

/// Coordinates writes and reads across replicas in cluster mode.
pub struct ClusterCoordinator {
    pub(crate) ring: Arc<ArcSwap<TokenRing>>,
    pub(crate) peer_manager: Arc<PeerManager>,
    pub(crate) local_node_id: u64,
    pub(crate) storage: Arc<StorageEngine>,
    pub(crate) default_rf: usize,
    pub(crate) default_cl: ConsistencyLevel,
    /// Optional hint store — when `Some`, failed remote replicas receive hints
    /// after a successful quorum write.  When `None` (e.g. in unit tests),
    /// hint storage is skipped.
    pub(crate) hint_store: Option<Arc<HintStore>>,
    /// Read repair metrics (attempted/succeeded/failed counters).
    pub repair_metrics: Arc<ReadRepairMetrics>,
    /// Bounded sink for async anti-entropy repair requests fired by the read
    /// path when it serves a read around a corrupt local SSTable. The repair
    /// scheduler drains this to refill the affected token range from a healthy
    /// replica (LOCKED DESIGN: serve now, repair in the background).
    pub(crate) anti_entropy_repair_queue: Arc<crate::coordinator::read::AntiEntropyRepairQueue>,
    /// Optional snapshot of Raft state for index-aware replica selection.
    pub(crate) raft_state: Option<Arc<ArcSwap<RaftState>>>,
    /// Bounded semaphore limiting concurrent in-flight writes. Prevents bulk
    /// CQL inserts from saturating the tokio runtime and starving Raft.
    pub(crate) write_semaphore: Arc<tokio::sync::Semaphore>,
    /// Permits for post-quorum drains (see [`DEFAULT_POST_QUORUM_DRAIN_LIMIT`]).
    pub(crate) post_quorum_drain_semaphore: Arc<tokio::sync::Semaphore>,
    /// Capacity of `post_quorum_drain_semaphore`, so a caller can wait for
    /// every drain to finish.
    pub(crate) post_quorum_drain_limit: usize,
    /// Long-lived tasks that drive post-quorum drains, so a write with
    /// replicas still outstanding spawns no task of its own (t_893c8af8).
    pub(crate) post_quorum_drainer: Arc<post_quorum_drainer::PostQuorumDrainer>,
    /// ADR-020 streaming range-read dispatch table. Shared with the
    /// `StreamFrameRouter` registered in `HandlerRegistry` — the
    /// router decodes the leading `request_id` of every inbound
    /// `RangeReadStream*` frame and pushes it onto the receiver this
    /// coordinator registered before sending the request.
    pub(crate) stream_router: Arc<StreamRouter>,
    /// Monotonic counter for generating per-call `request_id`s in
    /// streaming range reads. Seeded into a randomized high range so
    /// late chunks from a pre-restart coordinator cannot collide with
    /// freshly registered low request IDs after restart.
    pub(crate) next_request_id: Arc<AtomicU32>,
    /// When `true`, `coordinate_range_read_limited_rows` delegates to
    /// the ADR-020 streaming path instead of the legacy single-shot
    /// `RangeReadRequest` RPC. Toggled by
    /// `FERROSA_BULK_STREAMING_RANGE_READ=0` at process start opts
    /// into the legacy single-shot range RPC for mixed-version
    /// rolling upgrades. Streaming is the default because the legacy
    /// path applies a hard partition cap and cannot serve complete
    /// full-scan semantics.
    pub(crate) streaming_range_reads: bool,
    /// When `true` (the default), no-`LIMIT` `fts_match` queries use the
    /// streaming fulltext protocol (t_4ae47a9f) instead of the legacy
    /// single-message `FulltextSearchRequest` union whose O(matches)
    /// materialization OOM-killed replicas (t_8fc24ce2).
    /// `FERROSA_BULK_STREAMING_FULLTEXT=0` opts into the legacy path for
    /// mixed-version rolling upgrades.
    pub(crate) streaming_fulltext: bool,
}

// The shared opt-out grammar (both switches), public in `crate::bulk_streaming`
// so other crates honour the range-read switch without copying it.
use crate::bulk_streaming::bulk_streaming_enabled;

fn stream_request_id_seed(random: u32, local_node_id: u64) -> u32 {
    let node_mix = (local_node_id as u32) ^ ((local_node_id >> 32) as u32);
    STREAM_REQUEST_ID_EPOCH_BIT | ((random ^ node_mix) & STREAM_REQUEST_ID_RANDOM_MASK)
}

fn fresh_stream_request_id_seed(local_node_id: u64) -> u32 {
    let bytes = *uuid::Uuid::new_v4().as_bytes();
    let random = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
        ^ u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]])
        ^ u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]])
        ^ u32::from_le_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]);
    stream_request_id_seed(random, local_node_id)
}

impl ClusterCoordinator {
    pub fn new(
        ring: Arc<ArcSwap<TokenRing>>,
        peer_manager: Arc<PeerManager>,
        local_node_id: u64,
        storage: Arc<StorageEngine>,
        default_rf: usize,
        default_cl: ConsistencyLevel,
    ) -> Self {
        let streaming_env = std::env::var(crate::bulk_streaming::RANGE_READ_ENV).ok();
        let streaming_range_reads = bulk_streaming_enabled(streaming_env.as_deref());
        let streaming_fulltext_env = std::env::var(crate::bulk_streaming::FULLTEXT_ENV).ok();
        let streaming_fulltext = bulk_streaming_enabled(streaming_fulltext_env.as_deref());
        // Report BOTH branches, matching the range-read flag below. The
        // fallback used to announce itself only when taken, so a node running
        // the streaming path said nothing and the two states were
        // indistinguishable in a log that had rotated.
        if streaming_fulltext {
            tracing::info!(
                configured = streaming_fulltext_env.as_deref().unwrap_or("default"),
                "coordinator: streaming fulltext search enabled"
            );
        } else {
            tracing::warn!(
                "coordinator: legacy single-message fulltext search enabled via \
                 FERROSA_BULK_STREAMING_FULLTEXT=0; broad no-LIMIT fts_match queries \
                 materialize the match set on every replica (t_8fc24ce2 OOM shape)"
            );
        }
        if streaming_range_reads {
            tracing::info!(
                configured = streaming_env.as_deref().unwrap_or("default"),
                "coordinator: ADR-020 streaming range reads enabled"
            );
        } else {
            tracing::warn!(
                "coordinator: legacy capped range reads enabled via FERROSA_BULK_STREAMING_RANGE_READ=0; uncapped full scans will fail rather than return partial results"
            );
        }
        let post_quorum_drain_limit =
            permit_limit_or_panic(POST_QUORUM_DRAIN_LIMIT_ENV, DEFAULT_POST_QUORUM_DRAIN_LIMIT);
        Self {
            ring,
            peer_manager,
            local_node_id,
            storage,
            default_rf,
            default_cl,
            hint_store: None,
            repair_metrics: Arc::new(ReadRepairMetrics::new()),
            anti_entropy_repair_queue: Arc::new(
                crate::coordinator::read::AntiEntropyRepairQueue::default(),
            ),
            raft_state: None,
            write_semaphore: Arc::new(tokio::sync::Semaphore::new(permit_limit_or_panic(
                WRITE_CONCURRENCY_LIMIT_ENV,
                DEFAULT_WRITE_CONCURRENCY_LIMIT,
            ))),
            post_quorum_drain_semaphore: Arc::new(tokio::sync::Semaphore::new(
                post_quorum_drain_limit,
            )),
            post_quorum_drain_limit,
            post_quorum_drainer: Arc::new(post_quorum_drainer::PostQuorumDrainer::new(
                post_quorum_drain_limit,
            )),
            stream_router: Arc::new(StreamRouter::new()),
            next_request_id: Arc::new(AtomicU32::new(fresh_stream_request_id_seed(local_node_id))),
            streaming_range_reads,
            streaming_fulltext,
        }
    }

    /// Borrow the shared `StreamRouter` so the cluster bootstrap can
    /// build a `StreamFrameRouter` against the same routing table.
    pub fn stream_router(&self) -> Arc<StreamRouter> {
        self.stream_router.clone()
    }

    /// Pull a fresh `request_id` for a streaming range read.
    pub(crate) fn next_stream_request_id(&self) -> u32 {
        self.next_request_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Attach a hint store to this coordinator.
    pub fn with_hint_store(mut self, hint_store: Arc<HintStore>) -> Self {
        self.hint_store = Some(hint_store);
        self
    }

    /// Return the data center of this coordinator's local node.
    ///
    /// Looks up `local_node_id` in the current token ring snapshot.
    /// Returns `None` if the local node is not (yet) registered.
    pub fn local_dc(&self) -> Option<String> {
        let ring = self.ring.load();
        ring.get_node(self.local_node_id)
            .map(|info| info.data_center.clone())
    }

    /// Resolve the replica **host ids** that own `token` under the keyspace
    /// `strategy` from the current ring snapshot. This is the cluster-mode source
    /// for an Accord transaction's participant set (ADR-021): the coordinator
    /// owns the ring, so replica placement stays here instead of leaking into the
    /// CQL/Postgres front-ends.
    pub fn replica_host_ids_for(
        &self,
        token: crate::raft::Token,
        strategy: &crate::ring::strategy::ReplicationStrategy,
    ) -> Vec<uuid::Uuid> {
        self.ring
            .load()
            .replica_host_ids_for_strategy(token, strategy)
    }

    /// Number of distinct nodes in the current ring snapshot.
    ///
    /// The ring's topology size — how many distinct voter/learner nodes the
    /// coordinator's current ring holds. (A table tombstone no longer keys its
    /// scope off this: `TRUNCATE` is replicated to *every* serving node at
    /// `ConsistencyLevel::All` via `WritePath::write_all_serving_nodes`, so it no
    /// longer depends on the ring's node count matching a replication factor.)
    pub fn node_count(&self) -> usize {
        self.ring.load().node_count()
    }

    /// Attach a Raft state snapshot for index-aware replica selection.
    pub fn with_raft_state(mut self, state: Arc<ArcSwap<RaftState>>) -> Self {
        self.raft_state = Some(state);
        self
    }
}

// ---------------------------------------------------------------------------
// MutationForwardHandler — receives MutationForward RPCs from coordinators
// ---------------------------------------------------------------------------

/// RPC handler that receives `MutationForward` messages from coordinators
/// and applies them to local storage.
pub struct MutationForwardHandler {
    storage: Arc<StorageEngine>,
}

impl MutationForwardHandler {
    pub fn new(storage: Arc<StorageEngine>) -> Self {
        Self { storage }
    }
}

#[async_trait::async_trait]
impl RpcHandler for MutationForwardHandler {
    async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
        let body = match msg {
            Message::MutationForward(b) => b,
            _ => return None,
        };
        let (mut mutation, sender) =
            match ferrosa_storage::Mutation::deserialize_with_layout(&body, None) {
                Ok(decoded) => decoded,
                Err(e) => {
                    // No ACK: the coordinator counts this replica as failed and
                    // hints it. The decode error used to be discarded.
                    metrics::inc_inbound_mutation_failure();
                    tracing::warn!(
                        %e,
                        bytes = body.len(),
                        "MutationForward body did not decode — not sending ACK"
                    );
                    return None;
                }
            };
        let row_count = mutation.rows.len();
        metrics::inc_inbound_mutation_forward(row_count);
        let table_id = TableId::new(mutation.keyspace.as_str(), mutation.table.as_str());
        // A coordinator can forward a write the instant CREATE or ALTER TABLE
        // commits, while this replica's apply is a moment behind, so wait for
        // the schema. Refusing is safe (no ACK, the coordinator hints it) but
        // leaves this replica short of the row until the hint arrives.
        let mapped =
            row_layout::map_to_local_when_ready(&self.storage, &mut mutation, sender.as_ref());
        if let Err(reason) = mapped.await {
            metrics::inc_inbound_mutation_failure();
            tracing::warn!(
                table = %table_id,
                %reason,
                waited_ms = row_layout::SCHEMA_ARRIVAL_WAIT.as_millis() as u64,
                "MutationForward does not fit this replica's schema — not sending ACK; \
                 the coordinator hints it"
            );
            return None;
        }
        for row in &mutation.rows {
            if let Err(e) = row_layout::store_mapped_row(&self.storage, &table_id, &mutation, row) {
                metrics::inc_inbound_mutation_failure();
                // CRITICAL: Do NOT return MutationAck when the write fails.
                // Returning ACK here would make the coordinator count this as a
                // successful replica write, but the data is NOT stored. This is
                // a phantom ACK that violates consistency guarantees.
                //
                // Common failure causes:
                // - Schema propagation lag: table not yet registered via Raft
                // - Storage errors: disk full, I/O failure
                //
                // By returning None (no response), the coordinator's send()
                // will timeout, treating this as a failed replica. The coordinator
                // will then store a hint for later replay.
                tracing::warn!(
                    %e,
                    table = %table_id,
                    "MutationForward write failed — not sending ACK"
                );
                return None;
            }
        }
        Some(Message::MutationAck(Bytes::new()))
    }
}

// ---------------------------------------------------------------------------
// TruncateForwardHandler — receives TruncateForward RPCs from coordinators
// ---------------------------------------------------------------------------

/// RPC handler that receives `TruncateForward` messages from coordinators
/// and truncates the specified table on local storage.
pub struct TruncateForwardHandler {
    storage: Arc<StorageEngine>,
}

impl TruncateForwardHandler {
    pub fn new(storage: Arc<StorageEngine>) -> Self {
        Self { storage }
    }
}

#[async_trait::async_trait]
impl RpcHandler for TruncateForwardHandler {
    async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
        let body = match msg {
            Message::TruncateForward(b) => b,
            _ => return None,
        };
        let table_id = match decode_truncate_payload(&body) {
            Some(t) => t,
            None => {
                tracing::warn!("TruncateForward: failed to decode payload");
                return None;
            }
        };
        if let Err(e) = self.storage.truncate_and_wait(&table_id).await {
            tracing::warn!(%e, table = %table_id, "TruncateForward failed — not sending ACK");
            return None;
        }
        Some(Message::TruncateAck(Bytes::new()))
    }
}

/// Encode a truncate payload: `[u16 ks_len][ks_bytes][u16 table_len][table_bytes]`
pub fn encode_truncate_payload(table_id: &TableId) -> Bytes {
    let size = 2 + table_id.keyspace.len() + 2 + table_id.table.len();
    let mut buf = Vec::with_capacity(size);
    buf.extend_from_slice(&(table_id.keyspace.len() as u16).to_be_bytes());
    buf.extend_from_slice(table_id.keyspace.as_bytes());
    buf.extend_from_slice(&(table_id.table.len() as u16).to_be_bytes());
    buf.extend_from_slice(table_id.table.as_bytes());
    Bytes::from(buf)
}

/// Decode a truncate payload back to a `TableId`.
fn decode_truncate_payload(body: &[u8]) -> Option<TableId> {
    if body.len() < 4 {
        return None;
    }
    let mut cursor = body;
    let ks_len = u16::from_be_bytes([cursor[0], cursor[1]]) as usize;
    cursor = &cursor[2..];
    if cursor.len() < ks_len + 2 {
        return None;
    }
    let keyspace = std::str::from_utf8(&cursor[..ks_len]).ok()?.to_string();
    cursor = &cursor[ks_len..];
    let tbl_len = u16::from_be_bytes([cursor[0], cursor[1]]) as usize;
    cursor = &cursor[2..];
    if cursor.len() < tbl_len {
        return None;
    }
    let table = std::str::from_utf8(&cursor[..tbl_len]).ok()?.to_string();
    Some(TableId::new(&keyspace, &table))
}

// ---------------------------------------------------------------------------
// RepairWriteHandler — receives RepairWrite RPCs from coordinators
// ---------------------------------------------------------------------------

/// RPC handler that receives `RepairWrite` messages from coordinators
/// performing inline read repair. Applies the mutation directly to local
/// storage without forwarding to other replicas (prevents cascade).
pub struct RepairWriteHandler {
    storage: Arc<StorageEngine>,
    metrics: Arc<metrics::ReadRepairMetrics>,
}

impl RepairWriteHandler {
    pub fn new(storage: Arc<StorageEngine>, metrics: Arc<metrics::ReadRepairMetrics>) -> Self {
        Self { storage, metrics }
    }
}

#[async_trait::async_trait]
impl RpcHandler for RepairWriteHandler {
    async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
        let body = match msg {
            Message::RepairWrite(b) => b,
            _ => return None,
        };
        let (mut mutation, sender) =
            match ferrosa_storage::Mutation::deserialize_with_layout(&body, None) {
                Ok(decoded) => decoded,
                Err(e) => {
                    tracing::warn!("RepairWriteHandler: failed to decode mutation: {e}");
                    self.metrics.inc_failed();
                    return None;
                }
            };
        let table_id = TableId::new(mutation.keyspace.as_str(), mutation.table.as_str());
        // No wait: the next read of the key repairs it again.
        if let Err(reason) = row_layout::map_to_local(&self.storage, &mut mutation, sender.as_ref())
        {
            row_layout::note_refused();
            self.metrics.inc_failed();
            tracing::warn!(
                table = %table_id,
                %reason,
                "RepairWriteHandler: the repair does not fit this replica's schema; not applied"
            );
            return None;
        }
        for row in &mutation.rows {
            if let Err(e) = row_layout::store_mapped_row(&self.storage, &table_id, &mutation, row) {
                tracing::warn!("RepairWriteHandler: storage write failed: {e}");
                self.metrics.inc_failed();
                return None;
            }
        }
        self.metrics.inc_succeeded();
        // Fire-and-forget: no response.
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pair::coordinator::encode_mutation;

    /// Absent is the default; a set value is used. A malformed or zero value
    /// is refused: this used to fall back to the default silently, so a typo
    /// ran the node with a limit nobody chose (t_7f337dc6).
    #[test]
    fn permit_limits_parse_override_default_when_absent_and_refuse_malformed() {
        let parse = |v| parse_permit_limit(WRITE_CONCURRENCY_LIMIT_ENV, v, 128);
        assert_eq!(parse(Some("512")), Ok(512));
        assert_eq!(parse(Some("  4096 ")), Ok(4096));
        assert_eq!(parse(None), Ok(128));
        for bad in ["0", "garbage", "-1", ""] {
            let err = parse(Some(bad)).expect_err(bad);
            assert!(err.contains(WRITE_CONCURRENCY_LIMIT_ENV), "{bad}: {err}");
        }
    }
    use crate::raft::{NodeInfo, NodeState};
    use crate::ring::TokenRing;
    use ferrosa_common::key::DecoratedKey;
    use ferrosa_common::schema::{ColumnDefinition, TableSchema};
    use ferrosa_common::{CellValue, PartitionKey, Token};
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
    use ferrosa_storage::{CommitLogConfig, CompactionConfig, Mutation, StorageEngineConfig};
    use uuid::Uuid;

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

    fn make_node(addr: &str) -> NodeInfo {
        NodeInfo {
            host_id: Uuid::new_v4(),
            addr: addr.to_string(),
            data_center: "dc1".to_string(),
            rack: "rack1".to_string(),
            state: NodeState::Normal,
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

    #[test]
    fn streaming_range_reads_are_enabled_by_default() {
        assert!(bulk_streaming_enabled(None));
    }

    #[test]
    fn streaming_range_reads_allow_explicit_legacy_opt_out() {
        for value in ["0", "false", "FALSE", "off", "OFF"] {
            assert!(
                !bulk_streaming_enabled(Some(value)),
                "{value} must disable streaming range reads"
            );
        }
    }

    #[test]
    fn streaming_range_reads_accept_explicit_enable_values() {
        for value in ["1", "true", "TRUE", "on", "anything-else"] {
            assert!(
                bulk_streaming_enabled(Some(value)),
                "{value} must keep streaming range reads enabled"
            );
        }
    }

    // ---- the fulltext flag ------------------------------------------------
    //
    // `streaming_fulltext` is parsed by the SAME predicate as
    // `streaming_range_reads` — deliberately, since both env vars share one
    // grammar. Until now nothing pinned that, and the predicate was named
    // after only one of its two callers, so tightening the range-read opt-out
    // would silently have changed how full-text search behaves.

    #[test]
    fn streaming_fulltext_is_enabled_by_default() {
        assert!(
            bulk_streaming_enabled(None),
            "an operator who sets nothing must get the streaming path, not the \
             legacy union that OOM-killed replicas"
        );
    }

    #[test]
    fn streaming_fulltext_allows_explicit_legacy_opt_out() {
        for value in ["0", "false", "FALSE", "off", "OFF"] {
            assert!(
                !bulk_streaming_enabled(Some(value)),
                "{value} must select the legacy fulltext path"
            );
        }
    }

    #[test]
    fn streaming_fulltext_accepts_explicit_enable_values() {
        for value in ["1", "true", "TRUE", "on", "anything-else"] {
            assert!(
                bulk_streaming_enabled(Some(value)),
                "{value} must keep streaming fulltext enabled"
            );
        }
    }

    /// An unrecognized spelling fails SAFE: it leaves streaming on rather than
    /// dropping to the legacy path. Worth pinning, because it means an operator
    /// who writes `False` or `no` has NOT opted out and gets no warning saying
    /// so — the accepted spellings are exactly the list above.
    #[test]
    fn an_unrecognized_opt_out_spelling_keeps_streaming_on() {
        for value in ["False", "No", "disabled", ""] {
            assert!(
                bulk_streaming_enabled(Some(value)),
                "{value:?} is not an accepted opt-out spelling, so streaming must stay on"
            );
        }
    }

    #[test]
    fn cross_dc_reads_use_the_registered_coordinator() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());

        let coordinator = ClusterCoordinator::new(
            Arc::new(ArcSwap::from_pointee(TokenRing::new())),
            Arc::new(PeerManager::new(
                Arc::new(ferrosa_net::config::NetConfig::default()),
                Uuid::new_v4(),
                Arc::new(NoopListener),
            )),
            1,
            storage,
            1,
            ConsistencyLevel::One,
        );

        let live = Arc::new(coordinator);
        let path = crate::WritePath::cluster(Arc::clone(&live));
        let placement = Arc::new(TokenRing::new());
        let strategy = crate::ring::strategy::ReplicationStrategy::NetworkTopology {
            dc_rf: [("east".into(), 1), ("west".into(), 1)]
                .into_iter()
                .collect(),
        };
        let reads = path.reads_on(&strategy, Some(&placement));
        let crate::WritePath::Cluster(selected) = reads.path else {
            panic!()
        };
        assert!(Arc::ptr_eq(selected, &live));
        assert!(!Arc::ptr_eq(&placement, &live.ring.load_full()));
        let id = selected.next_stream_request_id();
        let mut rx = selected.stream_router().register(id, 1);
        live.stream_router()
            .route(
                id,
                Message::RangeReadStreamChunk(Bytes::from_static(b"west")),
            )
            .unwrap();
        assert!(
            matches!(rx.try_recv(), Ok(Message::RangeReadStreamChunk(chunk)) if chunk.as_ref() == b"west")
        );
        selected.stream_router().unregister(id);
    }

    #[test]
    fn fresh_coordinator_does_not_reuse_low_stream_request_ids_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());

        let coordinator = ClusterCoordinator::new(
            Arc::new(ArcSwap::from_pointee(TokenRing::new())),
            Arc::new(PeerManager::new(
                Arc::new(ferrosa_net::config::NetConfig::default()),
                Uuid::new_v4(),
                Arc::new(NoopListener),
            )),
            1,
            storage,
            1,
            ConsistencyLevel::One,
        );

        let request_id = coordinator.next_stream_request_id();
        assert_ne!(
            request_id, 1,
            "fresh coordinators must not restart streaming range-read request IDs at 1; \
             late internode chunks from a pre-restart stream are otherwise indistinguishable \
             from the first frames of a new stream"
        );
    }

    #[test]
    fn stream_request_id_seed_uses_restart_epoch_with_wrap_headroom() {
        let upper_bound = STREAM_REQUEST_ID_EPOCH_BIT + (1 << 30);

        for random in [0, 1, 42, u32::MAX] {
            let seed = stream_request_id_seed(random, 1);
            assert!(
                (STREAM_REQUEST_ID_EPOCH_BIT..upper_bound).contains(&seed),
                "seed {seed} must stay in the high restart-epoch range with at least 2^30 request IDs of headroom"
            );
        }
    }

    #[test]
    fn coordinator_has_repair_metrics() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());

        let local_node_id = 1u64;
        let ring = TokenRing::new();

        let coordinator = ClusterCoordinator::new(
            Arc::new(ArcSwap::from_pointee(ring)),
            Arc::new(PeerManager::new(
                Arc::new(ferrosa_net::config::NetConfig::default()),
                Uuid::new_v4(),
                Arc::new(NoopListener),
            )),
            local_node_id,
            storage,
            1,
            ConsistencyLevel::One,
        );

        // Metrics should start at zero.
        let text = coordinator.repair_metrics.to_prometheus_text();
        assert!(text.contains("ferrosa_read_repairs_attempted_total 0"));
    }

    #[tokio::test]
    async fn coordinate_write_local_replica_writes_to_storage() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let local_node_id = 1u64;
        let mut ring = TokenRing::new();
        ring.add_node(local_node_id, make_node("10.0.0.1:7000"));
        ring.assign_tokens(local_node_id, &[0, 100, 200]);

        let coordinator = ClusterCoordinator::new(
            Arc::new(ArcSwap::from_pointee(ring)),
            // PeerManager won't be used since we're the local replica
            Arc::new(PeerManager::new(
                Arc::new(ferrosa_net::config::NetConfig::default()),
                Uuid::new_v4(),
                Arc::new(NoopListener),
            )),
            local_node_id,
            storage.clone(),
            1, // RF=1
            ConsistencyLevel::One,
        );

        let table_id = TableId::new("test_ks", "test_tbl");
        let key = test_key();
        let row = test_row();

        coordinator
            .coordinate_write(
                &table_id,
                &key,
                crate::row_layout::planned_now(&coordinator.storage, &table_id, Arc::new(row)),
                1000,
            )
            .await
            .unwrap();

        // Verify the write landed in storage
        let result = storage.read(&table_id, &key).unwrap();
        assert!(result.is_some(), "local write should be readable");
    }

    #[tokio::test]
    async fn coordinate_write_unavailable_when_too_few_replicas() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let local_node_id = 1u64;
        let ring = TokenRing::new(); // empty ring, no replicas

        let coordinator = ClusterCoordinator::new(
            Arc::new(ArcSwap::from_pointee(ring)),
            Arc::new(PeerManager::new(
                Arc::new(ferrosa_net::config::NetConfig::default()),
                Uuid::new_v4(),
                Arc::new(NoopListener),
            )),
            local_node_id,
            storage.clone(),
            3, // RF=3
            ConsistencyLevel::Quorum,
        );

        let table_id = TableId::new("test_ks", "test_tbl");
        let key = test_key();
        let row = test_row();

        let result = coordinator
            .coordinate_write(
                &table_id,
                &key,
                crate::row_layout::planned_now(&coordinator.storage, &table_id, Arc::new(row)),
                1000,
            )
            .await;
        assert!(result.is_err());
        match result.unwrap_err().into_kind() {
            crate::error::ClusterErrorKind::Unavailable {
                required, alive, ..
            } => {
                assert_eq!(required, 2); // QUORUM of 3 = 2
                assert_eq!(alive, 0);
            }
            other => panic!("expected Unavailable, got: {other}"),
        }
    }

    #[tokio::test]
    async fn coordinate_read_local_replica_reads_from_storage() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let local_node_id = 1u64;
        let mut ring = TokenRing::new();
        ring.add_node(local_node_id, make_node("10.0.0.1:7000"));
        ring.assign_tokens(local_node_id, &[0, 100, 200]);

        let coordinator = ClusterCoordinator::new(
            Arc::new(ArcSwap::from_pointee(ring)),
            Arc::new(PeerManager::new(
                Arc::new(ferrosa_net::config::NetConfig::default()),
                Uuid::new_v4(),
                Arc::new(NoopListener),
            )),
            local_node_id,
            storage.clone(),
            1,
            ConsistencyLevel::One,
        );

        // Write directly to storage first
        let table_id = TableId::new("test_ks", "test_tbl");
        let key = test_key();
        let row = test_row();
        storage
            .write(&table_id, &key, Arc::new(row.clone()), 1000)
            .unwrap();

        // Read via coordinator
        let result = coordinator.coordinate_read(&table_id, &key).await.unwrap();
        assert!(result.is_some(), "should read back written data");
        let rows = result.unwrap();
        assert!(!rows.is_empty());
    }

    #[tokio::test]
    async fn mutation_forward_handler_applies_mutation() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let handler = MutationForwardHandler::new(storage.clone());

        let mutation = Mutation {
            layout: None,
            mutation_id: [0x90u8; 16],
            keyspace: "test_ks".into(),
            table: "test_tbl".into(),
            key: test_key(),
            rows: smallvec::smallvec![Arc::new(test_row())],
            timestamp: 1000,
        };
        let body = encode_mutation(&mutation);
        let msg = Message::MutationForward(body);

        let peer_id = (Uuid::new_v4(), "127.0.0.1:7000".parse().unwrap());
        let response = handler.handle(peer_id, msg).await;

        assert!(matches!(response, Some(Message::MutationAck(_))));

        // Verify the mutation was applied
        let table_id = TableId::new("test_ks", "test_tbl");
        let result = storage.read(&table_id, &test_key()).unwrap();
        assert!(result.is_some());
    }

    /// Found 2026-09-28 on a three-node cluster: right after CREATE TABLE, a
    /// replica whose Raft schema apply was a moment behind rejected forwarded
    /// writes with "table not registered". QUORUM succeeded on the other two,
    /// the lagging replica never got the rows, and CL=ONE reads from it stayed
    /// short (2495/2500) until repair. A replica must wait, bounded, for a
    /// schema that is still arriving rather than drop the write.
    #[tokio::test]
    async fn mutation_forward_waits_for_a_table_whose_schema_is_still_arriving() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        let handler = MutationForwardHandler::new(storage.clone());

        let registrar = {
            let storage = storage.clone();
            tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                register_test_table(&storage);
            })
        };

        let mutation = Mutation {
            layout: None,
            mutation_id: [0x91u8; 16],
            keyspace: "test_ks".into(),
            table: "test_tbl".into(),
            key: test_key(),
            rows: smallvec::smallvec![Arc::new(test_row())],
            timestamp: 1000,
        };
        let msg = Message::MutationForward(encode_mutation(&mutation));
        let peer_id = (Uuid::new_v4(), "127.0.0.1:7000".parse().unwrap());
        let response = handler.handle(peer_id, msg).await;
        registrar.await.unwrap();

        assert!(
            matches!(response, Some(Message::MutationAck(_))),
            "a write racing its own table's schema must be applied, not dropped"
        );
        let table_id = TableId::new("test_ks", "test_tbl");
        assert!(storage.read(&table_id, &test_key()).unwrap().is_some());
    }

    /// The wait is bounded: a table that never arrives still fails the write
    /// (no ACK), so the coordinator hints it instead of the handler hanging.
    #[tokio::test]
    async fn mutation_forward_for_a_table_that_never_arrives_is_not_acked() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        let handler = MutationForwardHandler::new(storage.clone());
        let mutation = Mutation {
            layout: None,
            mutation_id: [0x92u8; 16],
            keyspace: "test_ks".into(),
            table: "never_created".into(),
            key: test_key(),
            rows: smallvec::smallvec![Arc::new(test_row())],
            timestamp: 1000,
        };
        let msg = Message::MutationForward(encode_mutation(&mutation));
        let peer_id = (Uuid::new_v4(), "127.0.0.1:7000".parse().unwrap());
        let started = std::time::Instant::now();
        let response = handler.handle(peer_id, msg).await;
        assert!(response.is_none(), "an unknown table must not be ACKed");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "the schema wait must be bounded"
        );
    }

    #[test]
    fn truncate_payload_encode_decode_roundtrip() {
        let table_id = TableId::new("my_ks", "my_table");
        let encoded = encode_truncate_payload(&table_id);
        let decoded = decode_truncate_payload(&encoded).unwrap();
        assert_eq!(decoded.keyspace, "my_ks");
        assert_eq!(decoded.table, "my_table");
    }

    #[test]
    fn truncate_payload_decode_rejects_truncated() {
        assert!(decode_truncate_payload(&[]).is_none());
        assert!(decode_truncate_payload(&[0, 5, b'h', b'e']).is_none());
    }

    #[tokio::test]
    async fn truncate_forward_handler_clears_data() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        // Write some data first
        let table_id = TableId::new("test_ks", "test_tbl");
        storage
            .write(&table_id, &test_key(), Arc::new(test_row()), 1000)
            .unwrap();
        assert!(storage.read(&table_id, &test_key()).unwrap().is_some());

        // Send TruncateForward
        let handler = TruncateForwardHandler::new(storage.clone());
        let payload = encode_truncate_payload(&table_id);
        let msg = Message::TruncateForward(payload);
        let peer_id = (Uuid::new_v4(), "127.0.0.1:7000".parse().unwrap());
        let response = handler.handle(peer_id, msg).await;

        assert!(matches!(response, Some(Message::TruncateAck(_))));
        assert!(
            storage.read(&table_id, &test_key()).unwrap().is_none(),
            "data should be cleared after truncate"
        );
    }

    #[tokio::test]
    async fn truncate_forward_handler_no_ack_on_missing_table() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        // Do NOT register the table

        let handler = TruncateForwardHandler::new(storage.clone());
        let table_id = TableId::new("nonexistent_ks", "nonexistent_tbl");
        let payload = encode_truncate_payload(&table_id);
        let msg = Message::TruncateForward(payload);
        let peer_id = (Uuid::new_v4(), "127.0.0.1:7000".parse().unwrap());
        let response = handler.handle(peer_id, msg).await;

        assert!(
            response.is_none(),
            "should not ACK truncate of missing table"
        );
    }

    #[tokio::test]
    async fn coordinate_truncate_clears_local_data() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let local_node_id = 1u64;
        let mut ring = TokenRing::new();
        ring.add_node(local_node_id, make_node("10.0.0.1:7000"));
        ring.assign_tokens(local_node_id, &[0, 100, 200]);

        let coordinator = ClusterCoordinator::new(
            Arc::new(ArcSwap::from_pointee(ring)),
            Arc::new(PeerManager::new(
                Arc::new(ferrosa_net::config::NetConfig::default()),
                Uuid::new_v4(),
                Arc::new(NoopListener),
            )),
            local_node_id,
            storage.clone(),
            1,
            ConsistencyLevel::One,
        );

        // Write data
        let table_id = TableId::new("test_ks", "test_tbl");
        storage
            .write(&table_id, &test_key(), Arc::new(test_row()), 1000)
            .unwrap();
        assert!(storage.read(&table_id, &test_key()).unwrap().is_some());

        // Truncate via coordinator (single-node cluster, no remotes)
        coordinator.coordinate_truncate(&table_id).await.unwrap();

        assert!(
            storage.read(&table_id, &test_key()).unwrap().is_none(),
            "local data should be cleared after coordinate_truncate"
        );
    }

    /// No-op listener for tests that don't care about peer events.
    struct NoopListener;
    impl ferrosa_net::peer::PeerEventListener for NoopListener {
        fn on_peer_connected(&self, _peer: PeerId) {}
        fn on_peer_disconnected(&self, _peer: PeerId) {}
        fn on_peer_suspected(&self, _peer: PeerId) {}
        fn on_peer_recovered(&self, _peer_id: uuid::Uuid) {}
        fn on_peer_failed(&self, _peer_id: uuid::Uuid) {}
    }

    /// MutationForwardHandler must NOT return ACK when the write fails.
    /// Returning ACK on failure is a phantom acknowledgement that makes
    /// the coordinator believe the replica has the data when it doesn't.
    #[tokio::test]
    async fn mutation_forward_handler_no_ack_on_write_failure() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        // Deliberately do NOT register the test table — simulates schema
        // propagation lag where the table doesn't exist on this node yet.

        let handler = MutationForwardHandler::new(storage.clone());

        let mutation = Mutation {
            layout: None,
            mutation_id: [0x91u8; 16],
            keyspace: "nonexistent_ks".into(),
            table: "nonexistent_tbl".into(),
            key: test_key(),
            rows: smallvec::smallvec![Arc::new(test_row())],
            timestamp: 1000,
        };
        let body = encode_mutation(&mutation);
        let msg = Message::MutationForward(body);

        let peer_id = (Uuid::new_v4(), "127.0.0.1:7000".parse().unwrap());
        let response = handler.handle(peer_id, msg).await;

        // The handler must NOT return MutationAck when the write fails.
        // Returning None causes the coordinator's send() to timeout,
        // which correctly counts as a failed replica.
        assert!(
            response.is_none(),
            "MutationForwardHandler must NOT return ACK when write fails — \
             this would be a phantom ACK causing the coordinator to think the \
             replica has the data when it doesn't"
        );
    }

    #[test]
    fn local_dc_returns_coordinator_datacenter() {
        let local_node_id = 1u64;
        let mut ring = TokenRing::new();
        let mut node = make_node("10.0.0.1:7000");
        node.data_center = "us-east-1".to_string();
        ring.add_node(local_node_id, node);
        ring.assign_tokens(local_node_id, &[0]);

        let coordinator = ClusterCoordinator::new(
            Arc::new(ArcSwap::from_pointee(ring)),
            Arc::new(PeerManager::new(
                Arc::new(ferrosa_net::config::NetConfig::default()),
                Uuid::new_v4(),
                Arc::new(NoopListener),
            )),
            local_node_id,
            test_storage(tempfile::tempdir().unwrap().path()),
            1,
            ConsistencyLevel::One,
        );

        assert_eq!(coordinator.local_dc(), Some("us-east-1".to_string()));
    }

    /// P0-3, remote leg of read repair: the `RepairWrite` a coordinator sends
    /// must land the newest copy's static row and partition deletion on the
    /// stale replica, through the unchanged `Mutation` wire format.
    #[tokio::test]
    async fn remote_read_repair_carries_static_row_and_partition_deletion() {
        use crate::partition_state_fixture as fx;
        let dir = tempfile::tempdir().unwrap();
        let storage = fx::storage(dir.path());
        fx::seed_stale_row(&storage);
        let metrics = Arc::new(super::metrics::ReadRepairMetrics::new());
        let handler = super::RepairWriteHandler::new(storage.clone(), metrics.clone());

        let body = super::read::read_repair_body(
            &fx::table_id(),
            &fx::source_partition(),
            &storage.column_layout(&fx::table_id()).unwrap(),
        )
        .unwrap();
        let peer_id = (Uuid::new_v4(), "127.0.0.1:7000".parse().unwrap());
        handler.handle(peer_id, Message::RepairWrite(body)).await;

        assert_eq!(
            metrics
                .read_repairs_failed
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );
        fx::assert_receiver_matches_source(&storage, "remote read repair");
    }

    #[tokio::test]
    async fn repair_write_handler_applies_mutation() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let metrics = Arc::new(super::metrics::ReadRepairMetrics::new());
        let handler = super::RepairWriteHandler::new(storage.clone(), metrics.clone());

        let mutation = Mutation {
            layout: None,
            mutation_id: [0x91u8; 16],
            keyspace: "test_ks".into(),
            table: "test_tbl".into(),
            key: test_key(),
            rows: smallvec::smallvec![Arc::new(test_row())],
            timestamp: 1000,
        };
        let body = encode_mutation(&mutation);
        let msg = Message::RepairWrite(body);

        let peer_id = (Uuid::new_v4(), "127.0.0.1:7000".parse().unwrap());
        let response = handler.handle(peer_id, msg).await;

        // Fire-and-forget: no response expected.
        assert!(response.is_none(), "RepairWrite is fire-and-forget");

        // Verify the mutation was applied to storage.
        let table_id = TableId::new("test_ks", "test_tbl");
        let result = storage.read(&table_id, &test_key()).unwrap();
        assert!(result.is_some(), "repair write should land in storage");

        // Metrics should show one success.
        assert_eq!(
            metrics
                .read_repairs_succeeded
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
    }

    #[tokio::test]
    async fn repair_write_handler_ignores_wrong_message_type() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        let metrics = Arc::new(super::metrics::ReadRepairMetrics::new());
        let handler = super::RepairWriteHandler::new(storage, metrics);

        let peer_id = (Uuid::new_v4(), "127.0.0.1:7000".parse().unwrap());
        let msg = Message::Ping {
            nonce: 42,
            sent_at: 0,
        };
        let response = handler.handle(peer_id, msg).await;
        assert!(response.is_none());
    }

    #[tokio::test]
    async fn repair_write_handler_corrupt_body_increments_failed() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        let metrics = Arc::new(super::metrics::ReadRepairMetrics::new());
        let handler = super::RepairWriteHandler::new(storage, metrics.clone());

        let peer_id = (Uuid::new_v4(), "127.0.0.1:7000".parse().unwrap());
        let msg = Message::RepairWrite(Bytes::from_static(b"garbage"));
        let response = handler.handle(peer_id, msg).await;
        assert!(response.is_none());

        assert_eq!(
            metrics
                .read_repairs_failed
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
    }

    #[tokio::test]
    async fn coordinator_write_read_creates_spans() {
        let spans = crate::test_tracing::SpanNames::default();
        let _guard = crate::test_tracing::set_default(spans.clone());

        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let local_node_id = 1u64;
        let mut ring = TokenRing::new();
        ring.add_node(local_node_id, make_node("10.0.0.1:7000"));
        ring.assign_tokens(local_node_id, &[0, 100, 200]);

        let coordinator = ClusterCoordinator::new(
            Arc::new(ArcSwap::from_pointee(ring)),
            Arc::new(PeerManager::new(
                Arc::new(ferrosa_net::config::NetConfig::default()),
                Uuid::new_v4(),
                Arc::new(NoopListener),
            )),
            local_node_id,
            storage,
            1,
            ConsistencyLevel::One,
        );

        let table_id = TableId::new("test_ks", "test_tbl");
        let key = test_key();
        let row = test_row();

        coordinator
            .coordinate_write(
                &table_id,
                &key,
                crate::row_layout::planned_now(&coordinator.storage, &table_id, Arc::new(row)),
                1000,
            )
            .await
            .unwrap();
        coordinator.coordinate_read(&table_id, &key).await.unwrap();

        let recorded = spans.recorded();
        assert!(
            recorded.iter().any(|n| n == "cluster.write"),
            "expected 'cluster.write' span, got: {:?}",
            recorded
        );
        assert!(
            recorded.iter().any(|n| n == "cluster.read"),
            "expected 'cluster.read' span, got: {:?}",
            recorded
        );
    }

    /// Sizes in bytes of the futures a CQL request awaits on the cluster path
    /// (t_7cba4b23). Each is a field of the spawned per-request task's state
    /// machine, so its size is copied and faulted in at every spawn.
    fn cluster_request_future_sizes() -> Vec<(&'static str, usize)> {
        use std::mem::size_of_val;
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        let coordinator = Arc::new(ClusterCoordinator::new(
            Arc::new(ArcSwap::from_pointee(TokenRing::new())),
            Arc::new(PeerManager::new(
                Arc::new(ferrosa_net::config::NetConfig::default()),
                Uuid::new_v4(),
                Arc::new(NoopListener),
            )),
            1,
            storage.clone(),
            1,
            ConsistencyLevel::One,
        ));
        let path = crate::write_path::WritePath::Cluster(coordinator.clone());
        let table_id = TableId::new("test_ks", "test_tbl");
        let key = test_key();
        let row = Arc::new(test_row());
        let strategy = crate::ring::strategy::ReplicationStrategy::Simple {
            replication_factor: 3,
        };
        let cl = ConsistencyLevel::One;
        let mut sizes = vec![
            (
                "WritePath::write",
                size_of_val(&path.write(
                    &table_id,
                    &key,
                    crate::row_layout::planned_now(
                        path.local_engine().unwrap(),
                        &table_id,
                        row.clone(),
                    ),
                    1,
                    cl,
                    &strategy,
                )),
            ),
            (
                "coordinate_write_with",
                size_of_val(&coordinator.coordinate_write_with(
                    &table_id,
                    &key,
                    crate::row_layout::planned_now(&coordinator.storage, &table_id, row.clone()),
                    1,
                    cl,
                    3,
                )),
            ),
            (
                "coordinate_write_nts",
                size_of_val(&coordinator.coordinate_write_nts(
                    &table_id,
                    &key,
                    crate::row_layout::planned_now(&coordinator.storage, &table_id, row.clone()),
                    1,
                    cl,
                    &strategy,
                )),
            ),
            (
                "WritePath::pk_read_limited_rows",
                size_of_val(&path.pk_read_limited_rows(&table_id, &key, cl, &strategy, 0)),
            ),
            (
                "coordinate_read_with_limited_rows",
                size_of_val(
                    &coordinator.coordinate_read_with_limited_rows(&table_id, &key, cl, 3, 0),
                ),
            ),
            (
                "coordinate_read_nts_limited_rows",
                size_of_val(
                    &coordinator
                        .coordinate_read_nts_limited_rows(&table_id, &key, cl, &strategy, 0),
                ),
            ),
        ];
        sizes.sort_by_key(|(_, size)| std::cmp::Reverse(*size));
        sizes
    }

    /// Upper bound, in bytes, on each future in
    /// [`cluster_request_future_sizes`]. See the test below for the measured
    /// numbers this is calibrated from.
    const CLUSTER_REQUEST_FUTURE_MAX_BYTES: usize = 4096;

    /// t_7cba4b23: the write and read futures every CQL request awaits stay
    /// small. Before: `WritePath::write` 6352 B (the pair arm inline), the
    /// coordinator reads 7072-7248 B (peer dials and read repair inline).
    /// After boxing those cold paths: `WritePath::write` 688 B, reads
    /// 3800-3976 B. The bound is one page; it fails if a several-KiB cold
    /// path is inlined again. The reads are near it: shrinking them further
    /// is follow-up work (the CL=ONE and quorum gather paths share one future).
    #[tokio::test]
    async fn cluster_request_futures_stay_small() {
        let sizes = cluster_request_future_sizes();
        for (name, size) in &sizes {
            eprintln!("future size: {name:<36} {size:>7} bytes");
        }
        let oversized: Vec<_> = sizes
            .iter()
            .filter(|(_, size)| *size > CLUSTER_REQUEST_FUTURE_MAX_BYTES)
            .collect();
        assert!(
            oversized.is_empty(),
            "futures over {CLUSTER_REQUEST_FUTURE_MAX_BYTES} bytes: {oversized:?}; \
             box the cold path that sized them"
        );
    }
}

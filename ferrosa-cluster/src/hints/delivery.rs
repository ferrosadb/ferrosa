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

//! Background hint delivery task.
//!
//! When a peer recovers after a period of unavailability, [`HintDeliveryTask::run`]
//! drains that peer's hint files and replays each mutation as a
//! [`Message::MutationForward`] on the [`Lane::Data`] channel.
//!
//! # Protocol
//!
//! Hints were stored by the coordinator as the full encoded mutation bytes
//! (the same payload sent over the wire by `coordinate_write`), with the column
//! layout it had then. They are forwarded as stored unless the table's columns
//! have changed here since, which renumbers them (`row_layout`). A hint
//! stored by a build without layouts is forwarded as it is.
//!
//! # Failure handling
//!
//! If a send fails the task returns immediately, leaving the remaining hints
//! on disk.  The caller (typically `ModeController::on_peer_recovered`) is
//! responsible for re-spawning the task on the next recovery event.
//!
//! A hint whose table this node has dropped is discarded, not sent: no replica
//! can apply it, and stopping at it blocked every later hint for that peer.
//! Each discard is counted, and logged once per table and pass.
//!
//! # Cleanup
//!
//! After all hints have been successfully replayed `cleanup()` is called to
//! remove the peer's hint directory.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use uuid::Uuid;

use ferrosa_net::codec::Lane;
use ferrosa_net::message::Message;
use ferrosa_net::peer::PeerManager;
use ferrosa_storage::{StorageEngine, TableId};

use super::segment::HintRecord;
use super::{HintConfig, HintStore};
use crate::row_layout::rebase_stored;

// ---------------------------------------------------------------------------
// HintDeliveryTask
// ---------------------------------------------------------------------------

/// Peers the periodic sweep should start a delivery for: they have pending
/// hints, are live, and no delivery for them is already running.
///
/// Recovery-triggered delivery covers peers that went down and came back. A
/// replica that stays up but misses a write (a post-quorum timeout, a schema
/// it had not applied yet) produces no recovery event, so without this sweep
/// its hints were never delivered.
pub fn peers_due_for_hint_delivery(
    pending: &[Uuid],
    is_live: impl Fn(Uuid) -> bool,
    in_flight: &std::collections::HashSet<Uuid>,
) -> Vec<Uuid> {
    pending
        .iter()
        .copied()
        .filter(|peer| !in_flight.contains(peer) && is_live(*peer))
        .collect()
}

/// Hints of one delivery pass whose table this node has dropped, per table.
///
/// The answer for a table is read once per pass and stays right for the whole
/// pass: every hint in the pass was stored before it began, so a table found
/// dropped was dropped after its hints were written, even if a table of the
/// same name is created while the pass runs.
struct DroppedTables<'a> {
    storage: &'a StorageEngine,
    /// `None` for a table that exists, otherwise the hints discarded so far.
    discarded: HashMap<TableId, Option<usize>>,
}

impl<'a> DroppedTables<'a> {
    fn new(storage: &'a StorageEngine) -> Self {
        Self {
            storage,
            discarded: HashMap::new(),
        }
    }

    /// True if `hint` belongs to a dropped table and was discarded.
    fn discard(&mut self, peer_id: Uuid, hint: &HintRecord) -> bool {
        let table_id = TableId::new(&hint.keyspace, &hint.table);
        let storage = self.storage;
        let entry = self
            .discarded
            .entry(table_id)
            .or_insert_with_key(|table_id| match storage.table_was_dropped(table_id) {
                Ok(true) => {
                    tracing::warn!(
                        %peer_id,
                        table = %table_id,
                        "hint delivery: the table was dropped after these hints were stored; \
                         discarding them"
                    );
                    Some(0)
                }
                Ok(false) => None,
                Err(e) => {
                    tracing::error!(
                        %peer_id,
                        table = %table_id,
                        %e,
                        "hint delivery: cannot tell whether the table was dropped; sending its \
                         hints"
                    );
                    None
                }
            });
        let Some(count) = entry else {
            return false;
        };
        *count += 1;
        crate::coordinator::metrics::inc_hint_discarded_dropped_table();
        true
    }

    fn total(&self) -> usize {
        self.discarded.values().flatten().sum()
    }
}

/// Stateless namespace for the hint delivery background loop.
pub struct HintDeliveryTask;

/// Compare the original identity before rebasing column ordinals. Never
/// infer an incarnation from a client-supplied mutation timestamp.
fn hint_frame(
    storage: &StorageEngine,
    table: &TableId,
    row: Vec<u8>,
) -> Result<Option<Bytes>, String> {
    if let Some(rest) = row.strip_prefix(super::BOUND_HINT) {
        let id = Uuid::from_slice(rest.get(..16).ok_or("short hint identity")?)
            .map_err(|e| e.to_string())?;
        let current = storage
            .column_layout(table)
            .map_err(|e| e.to_string())?
            .table_uuid
            .ok_or("missing local table identity")?;
        if current != id {
            return Ok(None);
        }
        return Ok(Some(Bytes::from(row).slice(super::BOUND_HINT.len() + 16..)));
    }
    // A pre-upgrade hint is ambiguous after a name has been reused.
    // Keep it on disk for repair instead of risking resurrection.
    use ferrosa_storage::table_drops::{ledger_key, load};
    if load(storage.data_dir())
        .map_err(|e| e.to_string())?
        .contains_key(&ledger_key(table.keyspace(), table.table()))
    {
        return Err(format!(
            "legacy hint for reused table {table} requires repair"
        ));
    }
    Ok(Some(Bytes::from(row)))
}

impl HintDeliveryTask {
    /// Replay all stored hints for `peer_id` and clean up on success.
    ///
    /// Drains the hint store in FIFO order, sending each hint as a
    /// `MutationForward` message.  On any send failure the loop returns
    /// immediately without calling `cleanup()` so hints remain on disk for
    /// the next attempt.
    ///
    /// This function is `async` but not long-running by itself; it exits as
    /// soon as all hints have been delivered (or on the first failure).
    /// Callers should spawn it with `tokio::spawn`.
    pub async fn run(
        peer_id: Uuid,
        hint_store: Arc<HintStore>,
        peer_manager: Arc<PeerManager>,
        storage: Arc<StorageEngine>,
        config: &HintConfig,
    ) {
        let drain = match hint_store.drain(peer_id) {
            Ok(d) => d,
            Err(e) => {
                tracing::error!(%peer_id, "hint delivery: failed to open drain: {e}");
                return;
            }
        };

        // Collect all hints upfront so we don't hold a lock during async sends.
        // For very large hint stores this could be memory-intensive; a streaming
        // approach is left for a future optimisation (iterator-based chunked send).
        let mut iter = drain.peekable();
        let mut delivered = 0usize;
        let mut dropped_tables = DroppedTables::new(&storage);

        loop {
            // Collect one batch.
            let mut batch = Vec::with_capacity(config.delivery_batch_size);
            for hint in iter.by_ref().take(config.delivery_batch_size) {
                batch.push(hint);
            }

            if batch.is_empty() {
                break;
            }

            // Send each hint in the batch.
            for hint in batch {
                if dropped_tables.discard(peer_id, &hint) {
                    continue;
                }
                // The `row` field stores the encoded mutation the coordinator
                // forwarded, with the column layout it had then. A column
                // dropped since is taken out here: the peer would refuse it
                // for good and block every later hint.
                let table = TableId::new(&hint.keyspace, &hint.table);
                let frame = match hint_frame(&storage, &table, hint.row) {
                    Ok(Some(frame)) => frame,
                    Ok(None) => {
                        crate::coordinator::metrics::inc_hint_discarded_dropped_table();
                        continue;
                    }
                    Err(reason) => {
                        tracing::error!(%peer_id, %table, %reason, "retaining unresolved hint");
                        return;
                    }
                };
                let body = match rebase_stored(&storage, &frame) {
                    Ok(body) => body,
                    Err(reason) => {
                        tracing::error!(
                            %peer_id,
                            delivered,
                            %reason,
                            "hint delivery: a stored hint cannot be matched to its table; \
                             stopping, the hint stays on disk"
                        );
                        return;
                    }
                };
                match peer_manager
                    .send(peer_id, Message::MutationForward(body), Lane::Data)
                    .await
                {
                    Ok(Message::MutationAck(_)) => {
                        delivered += 1;
                    }
                    Ok(other) => {
                        tracing::warn!(
                            %peer_id,
                            delivered,
                            "hint delivery: unexpected response {:?}, stopping",
                            other.msg_type()
                        );
                        return;
                    }
                    Err(e) => {
                        tracing::warn!(
                            %peer_id,
                            delivered,
                            "hint delivery: send failed: {e}, stopping"
                        );
                        return;
                    }
                }
            }

            // Pause between batches to avoid overwhelming the recovering peer.
            tokio::time::sleep(Duration::from_millis(config.delivery_interval_ms)).await;
        }

        // Check if hints were evicted during the downtime — if so, some
        // mutations were permanently lost and anti-entropy repair is required.
        let discarded = dropped_tables.total();
        if hint_store.needs_repair(peer_id) {
            tracing::error!(
                %peer_id,
                delivered,
                discarded,
                "hint delivery complete but HINTS WERE EVICTED — some mutations \
                 were permanently lost. Anti-entropy repair is REQUIRED for this \
                 peer to reach consistency."
            );
        } else {
            tracing::info!(%peer_id, delivered, discarded, "hint delivery: all hints replayed");
        }
        hint_store.cleanup(peer_id);
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hints::{HintConfig, HintStore};
    use tempfile::TempDir;

    /// Hints for a replica that never went down were only delivered on a
    /// peer-recovery event, which such a replica never produces. The sweep
    /// picks every live peer with pending hints that is not already draining.
    #[test]
    fn sweep_selects_live_peers_with_pending_hints_not_already_draining() {
        let (live, down, busy) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        let pending = vec![live, down, busy];
        let in_flight: std::collections::HashSet<Uuid> = [busy].into_iter().collect();
        let due = peers_due_for_hint_delivery(&pending, |p| p != down, &in_flight);
        assert_eq!(due, vec![live]);
    }

    #[test]
    fn sweep_selects_nothing_without_pending_hints() {
        let due = peers_due_for_hint_delivery(&[], |_| true, &std::collections::HashSet::new());
        assert!(due.is_empty());
    }

    fn make_store(dir: &TempDir) -> Arc<HintStore> {
        let config = HintConfig {
            dir: dir.path().to_path_buf(),
            delivery_batch_size: 16,
            delivery_interval_ms: 0, // no sleep in tests
            ..HintConfig::default()
        };
        Arc::new(HintStore::new(config).unwrap())
    }

    fn store_hints(store: &HintStore, peer: Uuid, count: usize) {
        // Use a short, fixed-size row so the test is fast.
        let row = b"encoded_mutation_bytes".to_vec();
        for i in 0..count {
            store
                .store(
                    peer,
                    "ks",
                    "tbl",
                    format!("key_{i}").into_bytes(),
                    row.clone(),
                    i as i64,
                )
                .unwrap();
        }
    }

    // -----------------------------------------------------------------------
    // drain-and-cleanup smoke test (no real PeerManager)
    // -----------------------------------------------------------------------

    /// Verifies that the drain + cleanup path works correctly at the
    /// HintStore level — the foundation that HintDeliveryTask relies on.
    ///
    /// Full end-to-end delivery (with a real or mock PeerManager completing
    /// sends) is validated in docker smoke tests where two ferrosa nodes are
    /// running, because `PeerManager` is a concrete type without a trait
    /// abstraction for send injection.
    #[test]
    fn drain_yields_all_stored_hints() {
        let dir = TempDir::new().unwrap();
        let peer = Uuid::new_v4();
        let store = make_store(&dir);

        const N: usize = 100;
        store_hints(&store, peer, N);

        assert_eq!(store.pending_count(peer), N);

        let drain = store.drain(peer).unwrap();
        let records: Vec<_> = drain.collect();
        assert_eq!(records.len(), N, "drain must yield all {N} hints");

        // Timestamps should be in FIFO order.
        for (i, rec) in records.iter().enumerate() {
            assert_eq!(rec.timestamp, i as i64, "hint {i} out of order");
        }
    }

    #[test]
    fn cleanup_resets_pending_count() {
        let dir = TempDir::new().unwrap();
        let peer = Uuid::new_v4();
        let store = make_store(&dir);

        store_hints(&store, peer, 10);
        assert_eq!(store.pending_count(peer), 10);

        // Drain (simulates delivery consuming the hints).
        let drain = store.drain(peer).unwrap();
        let _consumed: Vec<_> = drain.collect();

        store.cleanup(peer);

        // After cleanup the in-memory record count is reset.
        assert_eq!(store.pending_count(peer), 0);
    }

    struct NoopListener;
    impl ferrosa_net::peer::PeerEventListener for NoopListener {
        fn on_peer_connected(&self, _peer: ferrosa_net::rpc::handler::PeerId) {}
        fn on_peer_disconnected(&self, _peer: ferrosa_net::rpc::handler::PeerId) {}
        fn on_peer_suspected(&self, _peer: ferrosa_net::rpc::handler::PeerId) {}
        fn on_peer_recovered(&self, _peer_id: Uuid) {}
        fn on_peer_failed(&self, _peer_id: Uuid) {}
    }

    fn engine_with_tables(dir: &std::path::Path, tables: &[&str]) -> Arc<StorageEngine> {
        let engine = StorageEngine::new(
            ferrosa_storage::StorageEngineConfig {
                commit_log: ferrosa_storage::CommitLogConfig {
                    log_dir: dir.to_path_buf(),
                    checkpoint_dir: dir.to_path_buf(),
                    archive: None,
                    ..Default::default()
                },
                compaction: ferrosa_storage::CompactionConfig::from_env(dir.join("compaction")),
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
            },
            None,
        )
        .unwrap();
        for table in tables {
            engine
                .register_table(ferrosa_common::schema::TableSchema {
                    keyspace: "ks".into(),
                    table: (*table).into(),
                    key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
                    clustering_columns: vec![],
                    static_columns: vec![],
                    regular_columns: vec![ferrosa_common::schema::ColumnDefinition {
                        name: "val".into(),
                        type_name: "org.apache.cassandra.db.marshal.UTF8Type".into(),
                    }],
                    // Every table has an id, as CREATE TABLE gives it.
                    extensions: std::iter::once((
                        ferrosa_schema::TABLE_ID_EXTENSION.to_string(),
                        Uuid::new_v5(&Uuid::NAMESPACE_OID, table.as_bytes()).to_string(),
                    ))
                    .collect(),
                })
                .unwrap();
        }
        Arc::new(engine)
    }

    fn one_row_mutation(table: &str) -> ferrosa_storage::commitlog::Mutation {
        use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
        ferrosa_storage::commitlog::Mutation::new(
            "ks".into(),
            table.into(),
            ferrosa_common::key::DecoratedKey {
                token: ferrosa_common::Token(42),
                key: ferrosa_common::PartitionKey::new(vec![1, 2, 3]),
            },
            vec![Arc::new(Row {
                clustering: vec![],
                cells: vec![(0, ferrosa_common::CellValue::live(b"hello".to_vec(), 1000))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(1000),
            })],
            1000,
        )
    }

    /// A peer that applies forwarded mutations to `remote`, and the local peer
    /// manager connected to it.
    async fn peer_serving(
        remote: &Arc<StorageEngine>,
    ) -> (
        Uuid,
        Arc<PeerManager>,
        Arc<ferrosa_net::rpc::server::RpcServer>,
    ) {
        use ferrosa_net::config::NetConfig;
        let net = NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            data_lane_timeout: Duration::from_secs(1),
            ..NetConfig::default()
        };
        let peer = Uuid::new_v4();
        let registry = Arc::new(ferrosa_net::rpc::HandlerRegistry::new());
        registry.register(
            ferrosa_net::codec::MsgType::MutationForward,
            Arc::new(crate::MutationForwardHandler::new(remote.clone())),
        );
        let server = Arc::new(ferrosa_net::rpc::server::RpcServer::new(
            net.clone(),
            peer,
            registry,
        ));
        let addr = server.start_and_get_addr().await.unwrap();
        let peers = Arc::new(PeerManager::new(
            Arc::new(net),
            Uuid::new_v4(),
            Arc::new(NoopListener),
        ));
        peers.ensure_peer(peer, &addr.to_string()).await.unwrap();
        (peer, peers, server)
    }

    /// Store a hint for one row of `ks.table`, as the coordinator does.
    fn hint_one_row(store: &HintStore, peer: Uuid, table: &str) {
        let row = crate::pair::coordinator::encode_mutation(&one_row_mutation(table)).to_vec();
        store
            .store(peer, "ks", table, vec![1, 2, 3], row, 1000)
            .unwrap();
    }

    /// RED for t_20ed2fe1. A hint for a table that was dropped since can never
    /// be applied: the peer does not acknowledge it, delivery stops there, and
    /// the next attempt starts with the same hint. Every later hint for that
    /// peer, for tables that still exist, was never delivered.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_hint_for_a_dropped_table_does_not_block_the_hints_after_it() {
        let (local_dir, peer_dir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let local = engine_with_tables(local_dir.path(), &["gone", "kept"]);
        let remote = engine_with_tables(peer_dir.path(), &["gone", "kept"]);

        let (peer, peers, server) = peer_serving(&remote).await;

        let hints_dir = TempDir::new().unwrap();
        let store = make_store(&hints_dir);
        for table in ["gone", "kept"] {
            hint_one_row(&store, peer, table);
        }
        // The DROP reaches both nodes after the hints were stored.
        let gone = ferrosa_storage::TableId::new("ks", "gone");
        local.unregister_table(&gone).unwrap();
        remote.unregister_table(&gone).unwrap();

        let config = HintConfig {
            delivery_interval_ms: 0,
            ..HintConfig::default()
        };
        HintDeliveryTask::run(peer, store.clone(), peers, local.clone(), &config).await;

        let kept = ferrosa_storage::TableId::new("ks", "kept");
        let key = one_row_mutation("kept").key;
        assert!(
            remote.read(&kept, &key).unwrap().is_some(),
            "the hint stored after the dropped table's hint must reach the peer"
        );
        assert_eq!(
            store.pending_count(peer),
            0,
            "nothing is left to deliver to the peer"
        );
        server.shutdown(Duration::from_millis(50)).await;
    }

    /// t_8962cef3. A hint names its table by keyspace and name only. When the
    /// table is dropped and created again before the hint is delivered, the
    /// dropped table's row must not appear in the new table. The drop deleted
    /// it, and the client was told so.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_hint_for_a_dropped_table_is_not_applied_to_its_replacement() {
        let (local_dir, peer_dir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let local = engine_with_tables(local_dir.path(), &["t"]);
        let remote = engine_with_tables(peer_dir.path(), &["t"]);
        let (peer, peers, server) = peer_serving(&remote).await;

        let hints_dir = TempDir::new().unwrap();
        let store = make_store(&hints_dir);
        hint_one_row(&store, peer, "t");

        // The same CREATE TABLE gives the new table the same new id on each node.
        let new_id = Uuid::new_v4().to_string();
        let table = TableId::new("ks", "t");
        for engine in [&local, &remote] {
            let mut schema = engine.table_schema(&table).unwrap();
            engine.unregister_table(&table).unwrap();
            schema
                .extensions
                .insert(ferrosa_schema::TABLE_ID_EXTENSION.into(), new_id.clone());
            engine.register_table(schema).unwrap();
        }

        let config = HintConfig {
            delivery_interval_ms: 0,
            ..HintConfig::default()
        };
        HintDeliveryTask::run(peer, store.clone(), peers, local.clone(), &config).await;

        let key = one_row_mutation("t").key;
        let found = remote.read(&table, &key).unwrap();
        assert!(
            found.is_none(),
            "a row of the dropped table came back in the new table of the same name: {found:?}"
        );
        server.shutdown(Duration::from_millis(50)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn hints_keep_only_the_matching_incarnation() {
        let (local_dir, peer_dir, hints_dir) = (
            TempDir::new().unwrap(),
            TempDir::new().unwrap(),
            TempDir::new().unwrap(),
        );
        let local = engine_with_tables(local_dir.path(), &["t"]);
        let remote = engine_with_tables(peer_dir.path(), &["t"]);
        let (peer, peers, server) = peer_serving(&remote).await;
        let store = make_store(&hints_dir);
        let table = TableId::new("ks", "t");
        let old = local.column_layout(&table).unwrap().table_uuid.unwrap();
        let new = Uuid::new_v4();
        for engine in [&local, &remote] {
            let mut schema = engine.table_schema(&table).unwrap();
            engine.unregister_table(&table).unwrap();
            schema
                .extensions
                .insert(ferrosa_schema::TABLE_ID_EXTENSION.into(), new.to_string());
            engine.register_table(schema).unwrap();
        }
        let body = crate::pair::coordinator::encode_mutation(&one_row_mutation("t"));
        assert!(
            hint_frame(&local, &table, crate::hints::bind_hint(Some(old), &body))
                .unwrap()
                .is_none()
        );
        for id in [old, new] {
            store
                .store(
                    peer,
                    "ks",
                    "t",
                    vec![1, 2, 3],
                    crate::hints::bind_hint(Some(id), &body),
                    1000,
                )
                .unwrap();
        }
        HintDeliveryTask::run(
            peer,
            store.clone(),
            peers,
            local.clone(),
            &HintConfig::default(),
        )
        .await;
        assert!(remote
            .read(&table, &one_row_mutation("t").key)
            .unwrap()
            .is_some());
        assert_eq!(store.pending_count(peer), 0);
        server.shutdown(Duration::from_millis(50)).await;
    }

    /// Only a recorded drop discards a hint. A table this node does not have
    /// but never dropped may be one whose schema has not arrived yet, and a
    /// table that exists again under the same name takes writes.
    #[test]
    fn only_a_recorded_drop_discards_a_hint() {
        let dir = TempDir::new().unwrap();
        let engine = engine_with_tables(dir.path(), &["gone", "again"]);
        for table in ["gone", "again"] {
            engine.unregister_table(&TableId::new("ks", table)).unwrap();
        }
        let schema_dir = TempDir::new().unwrap();
        let again = engine_with_tables(schema_dir.path(), &["again"])
            .table_schema(&TableId::new("ks", "again"))
            .unwrap();
        engine.register_table(again).unwrap();

        let mut dropped = DroppedTables::new(&engine);
        let mut discarded = |table: &str| {
            let hint = HintRecord {
                timestamp: 1000,
                keyspace: "ks".into(),
                table: table.into(),
                key: vec![1],
                row: vec![],
            };
            dropped.discard(Uuid::nil(), &hint)
        };
        assert!(discarded("gone"), "dropped and not re-created");
        assert!(!discarded("again"), "dropped, then created again");
        assert!(!discarded("unknown"), "never existed here");
        assert!(discarded("gone"), "the second hint for a dropped table");
        assert_eq!(dropped.total(), 2);
    }

    /// Verifies partial-drain semantics: if we only consume part of the
    /// stream and then return (simulating a peer failure mid-delivery),
    /// the remaining hints survive on disk.
    ///
    /// This mirrors the `delivery_pauses_on_peer_failure` contract: the
    /// task returns without calling `cleanup()`, leaving unconsumed hints.
    #[test]
    fn partial_drain_leaves_hints_on_disk() {
        let dir = TempDir::new().unwrap();
        let peer = Uuid::new_v4();
        let store = make_store(&dir);

        const N: usize = 50;
        store_hints(&store, peer, N);

        // Consume only half.
        {
            let drain = store.drain(peer).unwrap();
            let _half: Vec<_> = drain.take(N / 2).collect();
            // drain is dropped here; no cleanup called.
        }

        // A second drain picks up only the remaining hints that were not
        // consumed by the first partial drain.
        // Note: because segment files are not deleted mid-drain, the second
        // drain re-reads from the beginning of each segment.  This is
        // intentional — it guarantees at-least-once delivery semantics.
        let drain2 = store.drain(peer).unwrap();
        let remaining: Vec<_> = drain2.collect();
        assert!(
            !remaining.is_empty(),
            "hints must survive a partial drain (at-least-once delivery)"
        );
    }
}

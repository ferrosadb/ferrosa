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

//! RPC handlers for inbound bootstrap streaming messages.
//!
//! A single [`StreamHandler`] manages session state across the three-message
//! protocol (Start → Chunk → End) for both row-based and SSTable file-based
//! streaming. Sessions are tracked in a `DashMap` keyed by `session_id`.
//!
//! **Important:** `PeerManager::send()` awaits a response. Handlers MUST return
//! `Some(Message)` — returning `None` causes the sender to block until the
//! Bulk lane times out.

use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use dashmap::DashMap;

use ferrosa_net::message::Message;
use ferrosa_net::rpc::handler::{PeerId, RpcHandler};
use ferrosa_storage::engine::StorageEngine;

use super::receiver::{SstableStreamReceiver, SstableStreamSession, StreamReceiver, StreamSession};
use super::{
    SstableStreamChunkPayload, SstableStreamEndPayload, SstableStreamStartPayload,
    StreamChunkPayload, StreamEndAck, StreamEndOutcome, StreamEndPayload, StreamStartPayload,
};

/// Empty ack payload — minimal response to unblock the sender.
fn ack() -> Bytes {
    Bytes::from_static(b"ok")
}

/// `StreamEnd` reply carrying the receiver's verdict as a [`StreamEndAck`].
fn stream_end_reply(session_id: u64, outcome: StreamEndOutcome) -> Message {
    let ack = StreamEndAck {
        session_id,
        outcome,
    };
    match bincode::serialize(&ack) {
        Ok(bytes) => Message::StreamEnd(Bytes::from(bytes)),
        Err(e) => {
            // A verdict that cannot be encoded must not degrade into the
            // legacy `ok`: an empty body fails the sender's verification.
            tracing::error!(session_id, "StreamEnd: failed to encode verdict: {e}");
            Message::StreamEnd(Bytes::new())
        }
    }
}

// ---------------------------------------------------------------------------
// Row-based streaming handler
// ---------------------------------------------------------------------------

/// Handles `StreamStart`, `StreamChunk`, and `StreamEnd` messages.
///
/// Maintains in-flight sessions in a concurrent map so chunks from the same
/// session are accumulated correctly even when arriving on different
/// connection threads.
pub struct StreamHandler {
    storage: Arc<StorageEngine>,
    sessions: DashMap<u64, StreamSession>,
}

impl StreamHandler {
    pub fn new(storage: Arc<StorageEngine>) -> Self {
        Self {
            storage,
            sessions: DashMap::new(),
        }
    }
}

#[async_trait]
impl RpcHandler for StreamHandler {
    async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
        match msg {
            Message::StreamStart(b) => {
                let payload: StreamStartPayload = bincode::deserialize(&b)
                    .map_err(|e| tracing::error!("StreamStart: deserialize failed: {e}"))
                    .ok()?;
                let session_id = payload.session_id;
                let session = StreamReceiver::begin(payload);
                self.sessions.insert(session_id, session);
                Some(Message::StreamStart(ack()))
            }
            Message::StreamChunk(b) => {
                let payload: StreamChunkPayload = bincode::deserialize(&b)
                    .map_err(|e| tracing::error!("StreamChunk: deserialize failed: {e}"))
                    .ok()?;
                let session_id = payload.session_id;
                // The borrow of the session ends with this statement: removing a
                // session still borrowed from the map waits on itself.
                let applied = self
                    .sessions
                    .get_mut(&session_id)
                    .map(|mut session| session.apply_chunk(payload));
                match applied {
                    Some(Ok(())) => {}
                    Some(Err(e)) => {
                        tracing::error!(session_id, "StreamChunk: apply failed: {e}");
                        self.sessions.remove(&session_id);
                    }
                    None => tracing::warn!(
                        session_id,
                        "StreamChunk: no session found (missed StreamStart?)"
                    ),
                }
                Some(Message::StreamChunk(ack()))
            }
            Message::StreamEnd(b) => {
                let (payload, layout) =
                    match crate::row_layout::decode_with_layout::<StreamEndPayload>(&b) {
                        Ok(decoded) => decoded,
                        Err(e) => {
                            tracing::error!("StreamEnd: deserialize failed: {e}");
                            return Some(stream_end_reply(
                                0,
                                StreamEndOutcome::Rejected {
                                    reason: format!("StreamEnd payload did not decode: {e}"),
                                },
                            ));
                        }
                    };
                let session_id = payload.session_id;
                // The reply carries the verdict (P0-2): a sender that changes
                // membership must learn whether the data landed, not merely
                // that the message arrived.
                let outcome = if let Some((_, mut session)) = self.sessions.remove(&session_id) {
                    if let (Some(table), Some(layout)) = (session.table.as_ref(), &layout) {
                        crate::row_layout::await_columns(&self.storage, table, layout).await;
                    }
                    session.sender_layout = layout;
                    match session.finish(payload, &self.storage) {
                        Ok(result) => {
                            tracing::info!(
                                session_id,
                                applied = result.applied,
                                "stream: session complete"
                            );
                            StreamEndOutcome::Applied {
                                applied: result.applied,
                            }
                        }
                        Err(e) => {
                            tracing::error!(session_id, "StreamEnd: finish failed: {e}");
                            StreamEndOutcome::Rejected {
                                reason: e.to_string(),
                            }
                        }
                    }
                } else {
                    tracing::warn!(
                        session_id,
                        "StreamEnd: no session found (missed StreamStart?)"
                    );
                    StreamEndOutcome::Rejected {
                        reason: format!(
                            "no session {session_id} (StreamStart lost, or a chunk failed)"
                        ),
                    }
                };
                Some(stream_end_reply(session_id, outcome))
            }
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------
// SSTable file-based streaming handler
// ---------------------------------------------------------------------------

/// Handles `SstableStreamStart`, `SstableStreamChunk`, and `SstableStreamEnd`.
pub struct SstableStreamHandler {
    data_dir: PathBuf,
    sessions: DashMap<u64, SstableStreamSession>,
}

impl SstableStreamHandler {
    pub fn new(data_dir: PathBuf) -> Self {
        Self {
            data_dir,
            sessions: DashMap::new(),
        }
    }
}

#[async_trait]
impl RpcHandler for SstableStreamHandler {
    async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
        match msg {
            Message::SstableStreamStart(b) => {
                let payload: SstableStreamStartPayload = bincode::deserialize(&b)
                    .map_err(|e| {
                        tracing::error!("SstableStreamStart: deserialize failed: {e}");
                    })
                    .ok()?;
                let session_id = payload.session_id;
                let dest_dir = self.data_dir.join("sstables").join(format!(
                    "{}.{}/{}",
                    payload.keyspace, payload.table, payload.sstable_id
                ));
                let session = SstableStreamReceiver::begin(payload, dest_dir);
                self.sessions.insert(session_id, session);
                Some(Message::SstableStreamStart(ack()))
            }
            Message::SstableStreamChunk(b) => {
                let payload: SstableStreamChunkPayload = bincode::deserialize(&b)
                    .map_err(|e| {
                        tracing::error!("SstableStreamChunk: deserialize failed: {e}");
                    })
                    .ok()?;
                let session_id = payload.session_id;
                // The borrow of the session ends with this statement: removing a
                // session still borrowed from the map waits on itself.
                let applied = self
                    .sessions
                    .get_mut(&session_id)
                    .map(|mut session| session.apply_chunk(payload));
                match applied {
                    Some(Ok(())) => {}
                    Some(Err(e)) => {
                        tracing::error!(session_id, "SstableStreamChunk: apply failed: {e}");
                        self.sessions.remove(&session_id);
                    }
                    None => tracing::warn!(
                        session_id,
                        "SstableStreamChunk: no session found (missed Start?)"
                    ),
                }
                Some(Message::SstableStreamChunk(ack()))
            }
            Message::SstableStreamEnd(b) => {
                let payload: SstableStreamEndPayload = bincode::deserialize(&b)
                    .map_err(|e| {
                        tracing::error!("SstableStreamEnd: deserialize failed: {e}");
                    })
                    .ok()?;
                let session_id = payload.session_id;
                if let Some((_, session)) = self.sessions.remove(&session_id) {
                    match session.finish(payload) {
                        Ok(result) => {
                            tracing::info!(
                                session_id,
                                files = result.written_files.len(),
                                bytes = result.total_bytes,
                                "sstable_stream: session complete"
                            );
                        }
                        Err(e) => {
                            tracing::error!(session_id, "SstableStreamEnd: finish failed: {e}");
                        }
                    }
                } else {
                    tracing::warn!(
                        session_id,
                        "SstableStreamEnd: no session found (missed Start?)"
                    );
                }
                Some(Message::SstableStreamEnd(ack()))
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::streaming::sender::verify_stream_end_reply;
    use crate::streaming::{StreamEndAck, StreamEndOutcome};

    fn test_storage(dir: &std::path::Path) -> Arc<StorageEngine> {
        use ferrosa_storage::{CommitLogConfig, CompactionConfig, StorageEngineConfig};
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

    fn peer() -> PeerId {
        (uuid::Uuid::new_v4(), "127.0.0.1:7000".parse().unwrap())
    }

    async fn end_session(handler: &StreamHandler, session_id: u64, checksum: u32) -> Message {
        let start = StreamStartPayload {
            session_id,
            source_node: 1,
            token_range_start: i64::MIN,
            token_range_end: i64::MAX,
            estimated_bytes: 0,
        };
        handler
            .handle(
                peer(),
                Message::StreamStart(Bytes::from(bincode::serialize(&start).unwrap())),
            )
            .await
            .expect("StreamStart reply");
        let end = StreamEndPayload {
            session_id,
            total_mutations: 0,
            checksum,
        };
        handler
            .handle(
                peer(),
                Message::StreamEnd(Bytes::from(bincode::serialize(&end).unwrap())),
            )
            .await
            .expect("StreamEnd reply")
    }

    fn decode_ack(reply: &Message) -> StreamEndAck {
        let Message::StreamEnd(bytes) = reply else {
            panic!("expected a StreamEnd reply, got {reply:?}");
        };
        bincode::deserialize(bytes).expect("StreamEnd reply must carry a StreamEndAck verdict")
    }

    /// Run `test` on its own thread and runtime, and fail if it hangs: a
    /// handler that blocks on its own session map never returns to the runtime.
    fn must_finish(test: impl std::future::Future<Output = ()> + Send + 'static) {
        let (done, finished) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(test);
            done.send(()).unwrap();
        });
        finished
            .recv_timeout(std::time::Duration::from_secs(20))
            .expect("the handler must answer a chunk it cannot stage");
    }

    /// A chunk that cannot be staged (a full disk) ends its session. Removing
    /// the session while still borrowing it from the map blocked the runtime
    /// thread for good.
    #[test]
    fn a_row_chunk_that_cannot_be_staged_ends_the_session() {
        must_finish(async {
            let dir = tempfile::tempdir().unwrap();
            let handler = StreamHandler::new(test_storage(dir.path()));
            let session_id = crate::streaming::new_session_id();
            let mut session = StreamReceiver::begin(StreamStartPayload {
                session_id,
                source_node: 1,
                token_range_start: i64::MIN,
                token_range_end: i64::MAX,
                estimated_bytes: 0,
            });
            session.staging_error = Some("no space left on device".into());
            handler.sessions.insert(session_id, session);

            let chunk = StreamChunkPayload {
                session_id,
                mutations: vec![],
            };
            let chunk = Bytes::from(bincode::serialize(&chunk).unwrap());
            handler
                .handle(peer(), Message::StreamChunk(chunk))
                .await
                .expect("StreamChunk reply");
            assert!(handler.sessions.is_empty());
        });
    }

    #[test]
    fn an_sstable_chunk_that_cannot_be_staged_ends_the_session() {
        must_finish(async {
            let dir = tempfile::tempdir().unwrap();
            // A file where the staging directory's parent should be.
            std::fs::write(dir.path().join("sstables"), b"").unwrap();
            let handler = SstableStreamHandler::new(dir.path().to_path_buf());
            let session_id = crate::streaming::new_session_id();
            let start = SstableStreamStartPayload {
                session_id,
                source_node: 1,
                keyspace: "ks".into(),
                table: "t".into(),
                sstable_id: "1".into(),
                components: vec![crate::streaming::sstable_transfer::SSTableComponent {
                    name: "Data.db".into(),
                    size: 1,
                }],
                total_bytes: 1,
            };
            let start = Bytes::from(bincode::serialize(&start).unwrap());
            handler
                .handle(peer(), Message::SstableStreamStart(start))
                .await
                .expect("SstableStreamStart reply");
            assert_eq!(handler.sessions.len(), 1);

            let chunk = SstableStreamChunkPayload {
                session_id,
                component: "Data.db".into(),
                offset: 0,
                data: vec![1],
            };
            let chunk = Bytes::from(bincode::serialize(&chunk).unwrap());
            handler
                .handle(peer(), Message::SstableStreamChunk(chunk))
                .await
                .expect("SstableStreamChunk reply");
            assert!(handler.sessions.is_empty());
        });
    }

    /// Two sources stream to one receiver at once: both `StreamStart`s arrive
    /// before either `StreamEnd`. Returns each source's verdict.
    async fn interleave_two_sources(id_a: u64, id_b: u64) -> (StreamEndOutcome, StreamEndOutcome) {
        let dir = tempfile::tempdir().unwrap();
        let handler = StreamHandler::new(test_storage(dir.path()));
        let empty_checksum = crc32fast::Hasher::new().finalize();
        let send = |msg: Message| {
            let handler = &handler;
            async move { handler.handle(peer(), msg).await.expect("reply") }
        };
        let start_of = |session_id, source_node| {
            Message::StreamStart(Bytes::from(
                bincode::serialize(&StreamStartPayload {
                    session_id,
                    source_node,
                    token_range_start: i64::MIN,
                    token_range_end: i64::MAX,
                    estimated_bytes: 0,
                })
                .unwrap(),
            ))
        };
        let end_of = |session_id| {
            Message::StreamEnd(Bytes::from(
                bincode::serialize(&StreamEndPayload {
                    session_id,
                    total_mutations: 0,
                    checksum: empty_checksum,
                })
                .unwrap(),
            ))
        };
        send(start_of(id_a, 1)).await;
        send(start_of(id_b, 2)).await;
        let a = decode_ack(&send(end_of(id_a)).await).outcome;
        let b = decode_ack(&send(end_of(id_b)).await).outcome;
        (a, b)
    }

    /// Concurrent streams from two sources to one receiver both apply when
    /// their ids come from `new_session_id`. Every source used to number its
    /// sessions from 1; the second case pins what that did: the second source's
    /// `StreamStart` replaced the first's session, and one stream was rejected
    /// as unknown, which a membership change now treats as a failed transfer.
    #[tokio::test]
    async fn concurrent_sources_do_not_collide_on_session_ids() {
        let (id_a, id_b) = (
            crate::streaming::new_session_id(),
            crate::streaming::new_session_id(),
        );
        assert_ne!(id_a, id_b);
        let (a, b) = interleave_two_sources(id_a, id_b).await;
        assert_eq!(a, StreamEndOutcome::Applied { applied: 0 });
        assert_eq!(b, StreamEndOutcome::Applied { applied: 0 });

        let (a, b) = interleave_two_sources(1, 1).await;
        assert!(
            matches!(b, StreamEndOutcome::Rejected { .. }),
            "two sources both using session 1 collide (first {a:?}, second {b:?})"
        );
    }

    /// P0-2: a session whose checksum does not match must be reported as
    /// REJECTED to the sender. The reply used to be `b"ok"` regardless, so a
    /// decommission counted a discarded stream as moved data.
    #[tokio::test]
    async fn stream_end_reply_reports_a_checksum_mismatch_as_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let handler = StreamHandler::new(test_storage(dir.path()));
        let empty_checksum = crc32fast::Hasher::new().finalize();

        let reply = end_session(&handler, 7, empty_checksum.wrapping_add(1)).await;

        let ack = decode_ack(&reply);
        assert_eq!(ack.session_id, 7);
        assert!(
            matches!(&ack.outcome, StreamEndOutcome::Rejected { reason } if reason.contains("checksum")),
            "a checksum mismatch must be rejected, got {ack:?}"
        );
        assert!(verify_stream_end_reply(&reply, 7, 0).is_err());
    }

    /// The verified path: matching count and checksum reply `Applied`.
    #[tokio::test]
    async fn stream_end_reply_reports_an_applied_session() {
        let dir = tempfile::tempdir().unwrap();
        let handler = StreamHandler::new(test_storage(dir.path()));
        let empty_checksum = crc32fast::Hasher::new().finalize();

        let reply = end_session(&handler, 9, empty_checksum).await;

        assert_eq!(
            decode_ack(&reply),
            StreamEndAck {
                session_id: 9,
                outcome: StreamEndOutcome::Applied { applied: 0 },
            }
        );
        assert_eq!(verify_stream_end_reply(&reply, 9, 0).unwrap(), 0);
    }

    /// A `StreamEnd` for a session the receiver never started (a lost
    /// `StreamStart`, or a session dropped after a failed chunk) is rejected.
    #[tokio::test]
    async fn stream_end_reply_rejects_an_unknown_session() {
        let dir = tempfile::tempdir().unwrap();
        let handler = StreamHandler::new(test_storage(dir.path()));
        let end = StreamEndPayload {
            session_id: 11,
            total_mutations: 0,
            checksum: 0,
        };
        let reply = handler
            .handle(
                peer(),
                Message::StreamEnd(Bytes::from(bincode::serialize(&end).unwrap())),
            )
            .await
            .expect("StreamEnd reply");

        assert!(matches!(
            decode_ack(&reply).outcome,
            StreamEndOutcome::Rejected { .. }
        ));
    }

    /// The sender refuses a reply with no verdict (a pre-upgrade receiver's
    /// bare `ok`), a verdict for another session, and an applied count that
    /// does not match what was sent.
    #[test]
    fn sender_refuses_unverified_or_mismatched_replies() {
        let legacy = Message::StreamEnd(Bytes::from_static(b"ok"));
        assert!(
            verify_stream_end_reply(&legacy, 1, 3).is_err(),
            "a bare ok says nothing about whether the data landed"
        );

        let ack = |session_id, applied| {
            Message::StreamEnd(Bytes::from(
                bincode::serialize(&StreamEndAck {
                    session_id,
                    outcome: StreamEndOutcome::Applied { applied },
                })
                .unwrap(),
            ))
        };
        assert!(
            verify_stream_end_reply(&ack(2, 3), 1, 3).is_err(),
            "wrong session"
        );
        assert!(
            verify_stream_end_reply(&ack(1, 2), 1, 3).is_err(),
            "short apply"
        );
        assert_eq!(verify_stream_end_reply(&ack(1, 3), 1, 3).unwrap(), 3);
    }
}

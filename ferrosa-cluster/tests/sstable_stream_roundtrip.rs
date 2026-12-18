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

//! The bulk SSTable transfer, sender to receiver over a real connection: the
//! receiver ends up with byte-identical component files, and no message holds
//! more than one chunk of a file, whatever the file's size.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use ferrosa_cluster::streaming::handler::SstableStreamHandler;
use ferrosa_cluster::streaming::sender::{SstableSendRequest, StreamSender};
use ferrosa_cluster::streaming::SstableStreamChunkPayload;
use ferrosa_net::codec::MsgType;
use ferrosa_net::config::NetConfig;
use ferrosa_net::message::Message;
use ferrosa_net::peer::{PeerEventListener, PeerManager};
use ferrosa_net::rpc::handler::{HandlerRegistry, PeerId, RpcHandler};
use ferrosa_net::rpc::server::RpcServer;

struct NoopListener;
impl PeerEventListener for NoopListener {
    fn on_peer_connected(&self, _peer: PeerId) {}
    fn on_peer_disconnected(&self, _peer: PeerId) {}
    fn on_peer_suspected(&self, _peer: PeerId) {}
    fn on_peer_recovered(&self, _peer_id: uuid::Uuid) {}
    fn on_peer_failed(&self, _peer_id: uuid::Uuid) {}
}

/// Records the chunks a receiver is sent, then hands them to the production
/// handler.
struct Recording {
    inner: SstableStreamHandler,
    chunks: AtomicUsize,
    largest: AtomicUsize,
}

#[async_trait]
impl RpcHandler for Recording {
    async fn handle(&self, from: PeerId, msg: Message) -> Option<Message> {
        if let Message::SstableStreamChunk(bytes) = &msg {
            let chunk: SstableStreamChunkPayload = bincode::deserialize(bytes).unwrap();
            self.chunks.fetch_add(1, Ordering::SeqCst);
            self.largest.fetch_max(chunk.data.len(), Ordering::SeqCst);
        }
        self.inner.handle(from, msg).await
    }
}

fn net_config() -> NetConfig {
    NetConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        ..NetConfig::default()
    }
}

fn files_in(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name().to_string_lossy().into_owned(),
                std::fs::read(entry.path()).unwrap(),
            )
        })
        .collect()
}

/// Stream one generation whose Data.db is `data_len` bytes, in chunks of
/// `chunk_size`. Returns (chunks sent, largest chunk).
async fn round_trip(data_len: usize, chunk_size: usize) -> (usize, usize) {
    let source = tempfile::tempdir().unwrap();
    // Position-dependent bytes, so a chunk written at the wrong offset shows.
    let data: Vec<u8> = (0..data_len).map(|i| (i * 31 % 251) as u8).collect();
    std::fs::write(source.path().join("Data.db"), &data).unwrap();
    std::fs::write(source.path().join("Partitions.db"), [7u8; 200]).unwrap();
    // Empty for a generation with no clustered rows; it sends no chunk.
    std::fs::write(source.path().join("Rows.db"), []).unwrap();

    let destination = tempfile::tempdir().unwrap();
    let recording = Arc::new(Recording {
        inner: SstableStreamHandler::new(destination.path().to_path_buf()),
        chunks: AtomicUsize::new(0),
        largest: AtomicUsize::new(0),
    });
    let registry = Arc::new(HandlerRegistry::new());
    for kind in [
        MsgType::SstableStreamStart,
        MsgType::SstableStreamChunk,
        MsgType::SstableStreamEnd,
    ] {
        registry.register(kind, recording.clone());
    }
    let receiver = uuid::Uuid::new_v4();
    let server = Arc::new(RpcServer::new(net_config(), receiver, registry));
    let addr = server.start_and_get_addr().await.unwrap().to_string();
    let peers = PeerManager::new(
        Arc::new(net_config()),
        uuid::Uuid::new_v4(),
        Arc::new(NoopListener),
    );
    peers.ensure_peer(receiver, &addr).await.unwrap();

    let request = SstableSendRequest {
        sstable_dir: source.path(),
        keyspace: "ks",
        table: "tbl",
        sstable_id: "1",
        session_id: 42,
        source_node: 7,
        chunk_size,
    };
    let sent = StreamSender::send_sstable_files(&request, &peers, receiver)
        .await
        .unwrap();
    assert_eq!(sent, data_len as u64 + 200);
    assert_eq!(
        files_in(&destination.path().join("sstables/ks.tbl/1")),
        files_in(source.path()),
        "the receiver must hold every component, byte for byte"
    );
    (
        recording.chunks.load(Ordering::SeqCst),
        recording.largest.load(Ordering::SeqCst),
    )
}

#[tokio::test]
async fn a_streamed_sstable_arrives_whole_one_chunk_at_a_time() {
    // 1000 / 300 is three full chunks and one partial; Partitions.db is one more.
    assert_eq!(round_trip(1_000, 300).await, (5, 300));
    // Ten times the file is more messages, never a larger one.
    assert_eq!(round_trip(10_000, 300).await, (35, 300));
}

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

//! Module: A data lane over an in-memory socket whose writes are counted, for benchmarks.
//! Correctness: Drives the real lane actor and RPC client; only the socket is replaced. Compiled only with the `bench-support` feature.
//! Last revised: 2026-12-11
//! Last changed: Add the counted data lane used by `benches/lane_write_packing.rs`.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use tokio_util::codec::Framed;
use uuid::Uuid;

use crate::codec::{Frame, FrameHeader, InternodeCodec, Lane, MsgType};
use crate::config::NetConfig;
use crate::error::{NetError, Result};
use crate::handshake::accept_handshake;
use crate::lane_actor::{spawn_lane_actor, ActorReconnectContext, LaneHandle};
use crate::message::Message;
use crate::reconnect::LaneState;
use crate::rpc::client::RpcClient;
use crate::rpc::write_batch::test_io::{CountingStream, WriteProbe};
use crate::task_pool::TaskPool;

/// In-memory socket size: large enough that the writer never waits on it.
const DUPLEX: usize = 4 << 20;

/// A connected data lane whose socket counts its writes.
pub struct CountedLane {
    handle: LaneHandle,
    probe: WriteProbe,
}

impl CountedLane {
    /// Open a data lane to an in-memory peer that acknowledges every
    /// request with a `MutationAck`. Call inside a tokio runtime.
    pub async fn connect() -> Result<Self> {
        let (client_io, peer_io) = tokio::io::duplex(DUPLEX);
        let (client_io, probe) = CountingStream::counting_only(client_io);
        tokio::spawn(ack_every_request(peer_io));
        let config = Arc::new(NetConfig::default());
        let peer_addr: std::net::SocketAddr = "127.0.0.1:7999"
            .parse()
            .map_err(|e| NetError::Protocol(format!("bench peer address: {e}")))?;
        let client = RpcClient::connect_over_stream(
            Arc::clone(&config),
            Uuid::new_v4(),
            peer_addr,
            client_io,
        )
        .await?;
        let pool = TaskPool::current("bench-lane");
        let handle = spawn_lane_actor(Lane::Data, LaneState::Connected(Box::new(client)), |h| {
            ActorReconnectContext {
                lane: Lane::Data,
                config,
                local_host_id: Uuid::new_v4(),
                peer_host: peer_addr.to_string(),
                tls_connector: None,
                cancelled: h.cancel_token(),
                handle: h,
                task_pool: pool,
            }
        });
        Ok(Self { handle, probe })
    }

    /// Send one `MutationForward` carrying `body` and wait for its ack.
    pub async fn send_mutation(&self, body: Bytes) -> Result<()> {
        match self
            .handle
            .send(
                Message::MutationForward(body),
                Some(Duration::from_secs(30)),
            )
            .await?
        {
            Message::MutationAck(_) => Ok(()),
            other => Err(NetError::Protocol(format!(
                "bench peer answered {:?}, not MutationAck",
                other.msg_type()
            ))),
        }
    }

    /// Socket writes the client has made so far (handshake included).
    pub fn writes(&self) -> usize {
        self.probe.writes()
    }

    /// Bytes the client has written so far (handshake included).
    pub fn bytes_written(&self) -> usize {
        self.probe.bytes_len()
    }
}

/// The peer: complete the handshake, then answer each request with an
/// ack on the same stream.
async fn ack_every_request(io: tokio::io::DuplexStream) {
    let config = NetConfig::default();
    let mut framed = Framed::new(io, InternodeCodec::new(config.max_frame_body_size));
    if let Err(error) = accept_handshake(&mut framed, &config, Uuid::new_v4()).await {
        tracing::error!(%error, "bench peer: handshake failed");
        return;
    }
    while let Some(read) = framed.next().await {
        let request = match read {
            Ok(frame) => frame,
            Err(error) => {
                tracing::error!(%error, "bench peer: read failed");
                return;
            }
        };
        let body = if request.header.msg_type == MsgType::MutationGroup {
            let Ok(Message::MutationGroup(items)) =
                Message::decode(MsgType::MutationGroup, &mut request.body.clone())
            else {
                return;
            };
            Bytes::from_static(&[1; 8]).slice(..items.len())
        } else {
            Bytes::new()
        };
        let ack = Frame {
            header: FrameHeader::new(
                MsgType::MutationAck,
                Lane::Data,
                request.header.stream_id,
                body.len() as u32,
            ),
            body,
        };
        if let Err(error) = framed.send(ack).await {
            tracing::error!(%error, "bench peer: write failed");
            return;
        }
    }
}

#[tokio::test]
async fn benchmark_peer_acknowledges_every_queued_mutation() {
    let lane = CountedLane::connect().await.unwrap();
    let replies =
        futures::future::join_all((0..17).map(|_| lane.send_mutation(Bytes::from_static(b"row"))))
            .await;
    assert!(replies.iter().all(Result::is_ok), "{replies:?}");
}

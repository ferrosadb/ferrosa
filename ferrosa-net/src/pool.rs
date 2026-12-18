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

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use uuid::Uuid;

use crate::error::NetError;

use crate::codec::Lane;
use crate::config::NetConfig;
use crate::error::Result;
use crate::lane_actor::{
    spawn_lane_actor_on_pool_with_timeout, spawn_raft_lane_actor_with_timeout,
    ActorReconnectContext, LaneHandle, LaneStatusReport,
};
use crate::message::Message;
use crate::reconnect::LaneState;
use crate::rpc::client::RpcClient;
use crate::task_pool::TaskPool;

/// Outcome of checking all lane states in a [`PriorityPool`].
#[derive(Debug, PartialEq, Eq)]
pub enum LaneOutcome {
    /// All 3 lanes are `Connected`.
    AllConnected,
    /// At least one lane has `Failed` (exhausted all retry attempts).
    AnyFailed,
    /// At least one lane is still `Reconnecting` and none has `Failed`.
    StillReconnecting,
}

/// Maintains 3 connections to a peer — one per priority lane.
///
/// Each lane is owned by a dedicated actor task that processes commands
/// sequentially via an mpsc channel.  This design eliminates the cancel-safety
/// hazard of holding a `tokio::Mutex` across `await` points (network
/// round-trips).
///
/// If a lane's TCP connection drops, the actor's alive watcher triggers a
/// background reconnect task.  While reconnecting, `send`/`fire` return
/// [`crate::error::NetErrorKind::Reconnecting`].  After all attempts are exhausted the lane
/// goes `Dormant`; only a retired pool answers [`crate::error::NetErrorKind::LaneShutdown`].
pub struct PriorityPool {
    peer_host_id: Uuid,
    /// Resolved socket address from the initial connection.
    resolved_addr: SocketAddr,
    /// Peer's CQL broadcast address from handshake (if provided).
    peer_cql_broadcast: Option<String>,
    /// Peer's internode broadcast hostname from handshake (if provided).
    peer_internode_broadcast: Option<String>,
    /// Capability bits the peer advertised (`handshake::CAP_*`).
    peer_capabilities: u32,
    /// Peer's advertised data center from handshake (if provided).
    peer_data_center: Option<String>,
    /// Rack the peer advertised during handshake.
    peer_rack: Option<String>,
    raft: LaneHandle,
    data: LaneHandle,
    bulk: LaneHandle,
}

impl PriorityPool {
    /// Open 3 TCP connections to the peer (one per lane).
    ///
    /// `peer_host` is a hostname:port or IP:port string.  It is resolved via
    /// DNS for the initial connection and stored as-is in each lane actor's
    /// reconnect context so that DNS is re-resolved on every reconnect attempt.
    /// This allows peers that restart with a new container IP (e.g. after
    /// `docker compose up --force-recreate`) to be reconnected automatically.
    ///
    /// Builds TLS connector once and shares it across all 3 connections.
    /// Create RpcClient on a specific runtime (or the caller's if None).
    async fn connect_client_on(
        config: Arc<NetConfig>,
        local_host_id: Uuid,
        peer_addr: SocketAddr,
        tls_connector: Option<Arc<tokio_rustls::TlsConnector>>,
        task_pool: TaskPool,
    ) -> Result<RpcClient> {
        if let Some(rt) = task_pool.runtime_ref() {
            let cfg = config;
            let tls = tls_connector;
            let task_pool_for_client = task_pool.clone();
            rt.spawn(async move {
                RpcClient::connect_with_tls_on_pool(
                    cfg,
                    local_host_id,
                    peer_addr,
                    tls.as_deref(),
                    task_pool_for_client,
                )
                .await
            })
            .await
            .map_err(|e| NetError::Protocol(format!("runtime join error: {e}")))?
        } else {
            RpcClient::connect_with_tls_on_pool(
                config,
                local_host_id,
                peer_addr,
                tls_connector.as_deref(),
                task_pool,
            )
            .await
        }
    }

    /// Connect to a peer, creating one TCP connection per lane.
    ///
    /// Each client's IO loops are spawned on the provided runtime (or the
    /// caller's runtime if None). This keeps the main runtime free for
    /// supervision only.
    pub async fn connect(
        config: Arc<NetConfig>,
        local_host_id: Uuid,
        peer_host: &str,
        raft_runtime: Option<Arc<tokio::runtime::Runtime>>,
        data_runtime: Option<Arc<tokio::runtime::Runtime>>,
    ) -> Result<Self> {
        let peer_addr: SocketAddr =
            tokio::time::timeout(config.connect_timeout, tokio::net::lookup_host(peer_host))
                .await
                .map_err(|_| NetError::Timeout(format!("DNS resolution of '{peer_host}'")))?
                .map_err(NetError::Io)?
                .next()
                .ok_or_else(|| {
                    NetError::Protocol(format!("no address resolved for {peer_host}"))
                })?;

        let tls_connector = crate::tls::build_tls_connector(&config)?.map(Arc::new);
        let raft_task_pool = TaskPool::from_optional_runtime("raft-lane", raft_runtime.clone());
        let data_task_pool = TaskPool::from_optional_runtime("data-lane", data_runtime.clone());
        let bulk_task_pool = TaskPool::from_optional_runtime("bulk-lane", data_runtime.clone());

        let raft_client = Self::connect_client_on(
            Arc::clone(&config),
            local_host_id,
            peer_addr,
            tls_connector.clone(),
            raft_task_pool.clone(),
        )
        .await?;
        let data_client = Self::connect_client_on(
            Arc::clone(&config),
            local_host_id,
            peer_addr,
            tls_connector.clone(),
            data_task_pool.clone(),
        )
        .await?;
        let bulk_client = Self::connect_client_on(
            Arc::clone(&config),
            local_host_id,
            peer_addr,
            tls_connector.clone(),
            bulk_task_pool.clone(),
        )
        .await?;

        let peer_host_id = raft_client.peer_host_id();
        let peer_cql_broadcast = raft_client.peer_cql_broadcast().map(String::from);
        let peer_internode_broadcast = raft_client.peer_internode_broadcast().map(String::from);
        let peer_capabilities = raft_client.peer_capabilities();
        let peer_data_center = raft_client.peer_data_center().map(String::from);
        let peer_rack = raft_client.peer_rack().map(String::from);
        let peer_host = peer_host.to_owned();

        // For *reconnects*, prefer the peer's advertised, re-resolvable internode
        // broadcast hostname over the connect-time address. Callers frequently
        // pass an already-resolved IP (e.g. `SocketAddr::to_string()` from Raft
        // membership); re-resolving an IP is a no-op, so a peer that restarts with
        // a new IP would be retried at its dead address forever.
        // Fixes P3: lane reconnect uses stale IP when peer restarts with a new IP.
        let reconnect_host = pick_reconnect_host(&peer_host, peer_internode_broadcast.as_deref());

        // Spawn a lane actor for each connection.  The ctx_builder closure
        // captures the shared config/TLS state and wires up the reconnect
        // context with a handle back to the actor itself.
        let peer_label = format!("{}", peer_host_id.as_fields().0);
        let raft_config = Arc::clone(&config);
        let raft_peer_host = reconnect_host.clone();
        let raft_tls = tls_connector.clone();
        let raft_task_pool_for_ctx = raft_task_pool.clone();
        let raft = spawn_raft_lane_actor_with_timeout(
            Lane::Raft,
            LaneState::Connected(Box::new(raft_client)),
            config.lane_timeout(Lane::Raft),
            peer_label,
            move |h| ActorReconnectContext {
                lane: Lane::Raft,
                config: raft_config,
                local_host_id,
                peer_host: raft_peer_host,
                tls_connector: raft_tls,
                cancelled: h.cancel_token(),
                handle: h,
                task_pool: raft_task_pool_for_ctx,
            },
        );
        let data_config = Arc::clone(&config);
        let data_peer_host = reconnect_host.clone();
        let data_tls = tls_connector.clone();
        let data_task_pool_for_ctx = data_task_pool.clone();
        let data_ctx = move |h: LaneHandle| ActorReconnectContext {
            lane: Lane::Data,
            config: data_config,
            local_host_id,
            peer_host: data_peer_host,
            tls_connector: data_tls,
            cancelled: h.cancel_token(),
            handle: h,
            task_pool: data_task_pool_for_ctx,
        };
        let data = spawn_lane_actor_on_pool_with_timeout(
            Lane::Data,
            LaneState::Connected(Box::new(data_client)),
            config.lane_timeout(Lane::Data),
            data_task_pool,
            data_ctx,
        );

        let bulk_config = Arc::clone(&config);
        let bulk_peer_host = reconnect_host;
        let bulk_tls = tls_connector.clone();
        let bulk_task_pool_for_ctx = bulk_task_pool.clone();
        let bulk_ctx = move |h: LaneHandle| ActorReconnectContext {
            lane: Lane::Bulk,
            config: bulk_config,
            local_host_id,
            peer_host: bulk_peer_host,
            tls_connector: bulk_tls,
            cancelled: h.cancel_token(),
            handle: h,
            task_pool: bulk_task_pool_for_ctx,
        };
        let bulk = spawn_lane_actor_on_pool_with_timeout(
            Lane::Bulk,
            LaneState::Connected(Box::new(bulk_client)),
            config.lane_timeout(Lane::Bulk),
            bulk_task_pool,
            bulk_ctx,
        );

        Ok(Self {
            peer_host_id,
            resolved_addr: peer_addr,
            peer_cql_broadcast,
            peer_internode_broadcast,
            peer_capabilities,
            peer_data_center,
            peer_rack,
            raft,
            data,
            bulk,
        })
    }

    /// The peer's host_id, obtained during the handshake on the first connection.
    pub fn peer_host_id(&self) -> Uuid {
        self.peer_host_id
    }

    /// Peer's CQL broadcast address from the handshake, if provided.
    pub fn peer_cql_broadcast(&self) -> Option<&str> {
        self.peer_cql_broadcast.as_deref()
    }

    /// Peer's internode broadcast hostname from the handshake, if provided.
    pub fn peer_internode_broadcast(&self) -> Option<&str> {
        self.peer_internode_broadcast.as_deref()
    }

    /// Capability bits (`handshake::CAP_*`) the peer advertised.
    pub fn peer_capabilities(&self) -> u32 {
        self.peer_capabilities
    }

    /// Peer's advertised data center from the handshake, if provided.
    pub fn peer_data_center(&self) -> Option<&str> {
        self.peer_data_center.as_deref()
    }

    /// Peer's advertised rack from the handshake, if provided.
    pub fn peer_rack(&self) -> Option<&str> {
        self.peer_rack.as_deref()
    }

    /// The socket address resolved during the initial connection.
    pub fn resolved_addr(&self) -> SocketAddr {
        self.resolved_addr
    }

    fn handle(&self, lane: Lane) -> &LaneHandle {
        match lane {
            Lane::Raft => &self.raft,
            Lane::Data => &self.data,
            Lane::Bulk => &self.bulk,
        }
    }

    /// Send a request/response message on the given lane.
    ///
    /// Returns `Err(NetErrorKind::Reconnecting)` while the lane is reconnecting,
    /// or `Err(NetErrorKind::LaneShutdown)` if this pool's actors have exited (the pool
    /// was retired; resolve the peer's current pool again).
    pub async fn send(&self, msg: Message, lane: Lane) -> Result<Message> {
        self.handle(lane).send(msg, None).await
    }

    /// Send a request/response message on the given lane with a custom timeout.
    pub async fn send_with_timeout(
        &self,
        msg: Message,
        lane: Lane,
        timeout: Duration,
    ) -> Result<Message> {
        self.handle(lane).send(msg, Some(timeout)).await
    }

    /// Fire-and-forget a message on the given lane.
    pub async fn fire(&self, msg: Message, lane: Lane) -> Result<()> {
        self.handle(lane).fire(msg, None).await
    }

    /// Trigger an immediate reconnect for a single lane.
    ///
    /// No-op: the alive watcher attached to each lane actor handles
    /// reconnection automatically.  Retained for API compatibility.
    pub fn reconnect_lane(&self, _lane: Lane) {
        // Reconnection is driven by the alive watcher inside each lane actor.
    }

    /// Trigger an immediate reconnect for all 3 lanes concurrently.
    ///
    /// No-op: the alive watcher attached to each lane actor handles
    /// reconnection automatically.  Retained for API compatibility.
    pub fn reconnect_all_lanes(&self) {
        // Reconnection is driven by the alive watcher inside each lane actor.
    }

    /// Inspect the current state of all lanes.
    ///
    /// Returns:
    /// - [`LaneOutcome::AllConnected`] — all 3 lanes are `Connected`.
    /// - [`LaneOutcome::AnyFailed`] — at least one lane has exhausted retries.
    /// - [`LaneOutcome::StillReconnecting`] — all lanes are either `Connected`
    ///   or `Reconnecting`, with at least one still `Reconnecting`.
    pub async fn all_lanes_resolved(&self) -> LaneOutcome {
        let mut any_reconnecting = false;
        for handle in [&self.raft, &self.data, &self.bulk] {
            match handle.query_status().await {
                Ok(LaneStatusReport::Failed) | Ok(LaneStatusReport::Dormant) | Err(_) => {
                    return LaneOutcome::AnyFailed
                }
                Ok(LaneStatusReport::Reconnecting) => any_reconnecting = true,
                Ok(LaneStatusReport::Connected) => {}
            }
        }
        if any_reconnecting {
            LaneOutcome::StillReconnecting
        } else {
            LaneOutcome::AllConnected
        }
    }

    /// Stop all lane actors owned by this pool.
    ///
    /// Peer replacement uses this to retire actors connected to stale peer
    /// addresses so their alive watchers do not keep reconnecting to dead IPs.
    pub async fn shutdown(&self) {
        let ((), (), ()) = tokio::join!(
            self.raft.shutdown(),
            self.data.shutdown(),
            self.bulk.shutdown()
        );
    }
}

/// Choose the host string a lane uses for *reconnects*.
///
/// Prefers the peer's advertised, re-resolvable internode broadcast hostname
/// (learned during the handshake) over the connect-time address, which callers
/// frequently pass as an already-resolved IP. Because re-resolving a literal IP
/// is a no-op, pinning the reconnect host to an IP means a peer that restarts
/// with a new IP is retried at its dead address forever
/// (P3: lane-reconnect-stale-ip). A blank/whitespace broadcast is ignored.
fn pick_reconnect_host(connect_host: &str, peer_internode_broadcast: Option<&str>) -> String {
    peer_internode_broadcast
        .map(str::trim)
        .filter(|h| !h.is_empty())
        .unwrap_or(connect_host)
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::{Lane, MsgType};
    use crate::config::NetConfig;
    use crate::error::NetErrorKind;
    use crate::lane_actor::{spawn_lane_actor, ActorReconnectContext};
    use crate::message::Message;
    use crate::reconnect::LaneState;
    use crate::rpc::handler::{HandlerRegistry, PeerId, RpcHandler};
    use crate::rpc::server::RpcServer;
    use std::sync::Arc;
    use std::time::Duration;

    struct EchoPingHandler;

    #[async_trait::async_trait]
    impl RpcHandler for EchoPingHandler {
        async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
            match msg {
                Message::Ping { nonce, .. } => Some(Message::Pong {
                    nonce,
                    ping_recv_at: 0,
                    sent_at: 0,
                }),
                _ => None,
            }
        }
    }

    // --- P3 lane-reconnect-stale-ip: reconnect host selection ---

    #[test]
    fn reconnect_prefers_advertised_broadcast_hostname_over_connect_ip() {
        // Connect-time address is an already-resolved IP (e.g. a
        // `SocketAddr::to_string()` from Raft membership). The peer advertised a
        // re-resolvable hostname during the handshake, so reconnects must use it
        // — otherwise an IP change on peer restart strands the lane forever.
        assert_eq!(
            pick_reconnect_host("10.89.0.4:7000", Some("node1:7000")),
            "node1:7000",
        );
    }

    #[test]
    fn reconnect_falls_back_to_connect_host_without_usable_broadcast() {
        // No broadcast advertised: keep the connect-time host.
        assert_eq!(
            pick_reconnect_host("10.89.0.4:7000", None),
            "10.89.0.4:7000",
        );
        // Blank/whitespace broadcast is ignored, not used as a host.
        assert_eq!(pick_reconnect_host("node1:7000", Some("   ")), "node1:7000");
    }

    #[tokio::test]
    async fn queued_replica_writes_over_tcp_keep_their_own_outcomes() {
        let config = NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            ..NetConfig::default()
        };
        let registry = Arc::new(HandlerRegistry::new());
        use crate::rpc::{error_reply::RemoteFailureKind, HandlerOutcome};
        struct Apply;
        #[async_trait::async_trait]
        impl RpcHandler for Apply {
            async fn handle(&self, _: PeerId, msg: Message) -> Option<Message> {
                let Message::MutationForward(body) = msg else {
                    return None;
                };
                (body.as_ref() != b"bad").then(|| Message::MutationAck(bytes::Bytes::new()))
            }
            async fn handle_outcome(&self, from: PeerId, msg: Message) -> HandlerOutcome {
                match self.handle(from, msg).await {
                    Some(ack) => HandlerOutcome::Reply(ack),
                    None => HandlerOutcome::fail(RemoteFailureKind::NotReady, "waiting for schema"),
                }
            }
        }
        registry.register(MsgType::MutationForward, Arc::new(Apply));
        let server = Arc::new(RpcServer::new(
            config.clone(),
            uuid::Uuid::new_v4(),
            registry,
        ));
        let addr = server.start_and_get_addr().await.unwrap();

        let pool = PriorityPool::connect(
            Arc::new(config),
            uuid::Uuid::new_v4(),
            &addr.to_string(),
            None,
            None,
        )
        .await
        .unwrap();

        let replies = futures::future::join_all([b"one", b"bad", b"two"].into_iter().map(|v| {
            pool.send(
                Message::MutationForward(bytes::Bytes::from_static(v)),
                Lane::Data,
            )
        }))
        .await;
        assert!(
            matches!(
                &replies[..],
                [
                    Ok(Message::MutationAck(_)),
                    Err(e),
                    Ok(Message::MutationAck(_))
                ] if matches!(e.kind(), NetErrorKind::RemoteHandlerFailed {
                    msg_type: MsgType::MutationForward, kind: RemoteFailureKind::NotReady, detail
                } if detail == "waiting for schema")
            ),
            "{replies:?}"
        );
        pool.shutdown().await;
        server.shutdown(Duration::from_millis(50)).await;
    }

    #[tokio::test]
    async fn pool_connects_and_sends_on_each_lane() {
        let config = NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            ..NetConfig::default()
        };
        let registry = Arc::new(HandlerRegistry::new());
        registry.register(MsgType::Ping, Arc::new(EchoPingHandler));
        let server = Arc::new(RpcServer::new(
            config.clone(),
            uuid::Uuid::new_v4(),
            registry,
        ));
        let addr = server.start_and_get_addr().await.unwrap();

        let pool = PriorityPool::connect(
            Arc::new(config),
            uuid::Uuid::new_v4(),
            &addr.to_string(),
            None,
            None,
        )
        .await
        .unwrap();

        for lane in [Lane::Raft, Lane::Data, Lane::Bulk] {
            let resp = pool
                .send(
                    Message::Ping {
                        nonce: 1,
                        sent_at: 0,
                    },
                    lane,
                )
                .await
                .unwrap();
            assert!(matches!(resp, Message::Pong { nonce: 1, .. }));
        }

        pool.shutdown().await;
        server.shutdown(Duration::from_millis(50)).await;
    }

    /// A dropped TCP connection must stop dispatching work to the dead client
    /// while the lane's reconnect task is running (Fly/OpenRaft recovery path).
    #[tokio::test]
    async fn dropped_peer_transitions_lane_to_reconnecting() {
        use crate::codec::InternodeCodec;
        use crate::handshake::accept_handshake;
        use tokio::net::TcpListener;
        use tokio_util::codec::Framed;

        let config = NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            ..NetConfig::default()
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_config = config.clone();
        let server_task = tokio::spawn(async move {
            let mut connections = Vec::new();
            for _ in 0..3 {
                let (stream, _) = listener.accept().await.unwrap();
                let mut framed = Framed::new(
                    stream,
                    InternodeCodec::new(server_config.max_frame_body_size),
                );
                accept_handshake(&mut framed, &server_config, uuid::Uuid::new_v4())
                    .await
                    .unwrap();
                connections.push(framed);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            drop(connections);
        });

        let pool = PriorityPool::connect(
            Arc::new(config),
            uuid::Uuid::new_v4(),
            &addr.to_string(),
            None,
            None,
        )
        .await
        .unwrap();

        // Given: the peer disappears after the lane is connected.
        server_task.await.unwrap();

        // Then: the lane leaves Connected before reconnect backoff elapses.
        let status = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let status = pool.raft.query_status().await.unwrap();
                if status == LaneStatusReport::Reconnecting {
                    break status;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("lane must enter Reconnecting after the peer connection drops");
        assert_eq!(status, LaneStatusReport::Reconnecting);

        let result = pool
            .send(
                Message::Ping {
                    nonce: 7,
                    sent_at: 0,
                },
                Lane::Raft,
            )
            .await;
        assert!(
            matches!(result, Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::Reconnecting)),
            "new Raft work must fail transiently while reconnecting, got {result:?}"
        );

        pool.shutdown().await;
    }

    #[tokio::test]
    async fn dropped_peer_reconnects_all_lanes() {
        use crate::codec::InternodeCodec;
        use crate::handshake::accept_handshake;
        use tokio::net::TcpListener;
        use tokio::sync::oneshot;
        use tokio_util::codec::Framed;

        let config = NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            ..NetConfig::default()
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_config = config.clone();
        // One node answers every connection, as a real peer does. A fresh id per
        // connection would model different nodes, which lane reconnects now refuse.
        let server_id = uuid::Uuid::new_v4();
        let (reconnected_tx, reconnected_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let server_task = tokio::spawn(async move {
            let mut initial_connections = Vec::new();
            for _ in 0..3 {
                let (stream, _) = listener.accept().await.unwrap();
                let mut framed = Framed::new(
                    stream,
                    InternodeCodec::new(server_config.max_frame_body_size),
                );
                accept_handshake(&mut framed, &server_config, server_id)
                    .await
                    .unwrap();
                initial_connections.push(framed);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            drop(initial_connections);

            let mut replacement_connections = Vec::new();
            for _ in 0..3 {
                let (stream, _) = listener.accept().await.unwrap();
                let mut framed = Framed::new(
                    stream,
                    InternodeCodec::new(server_config.max_frame_body_size),
                );
                accept_handshake(&mut framed, &server_config, server_id)
                    .await
                    .unwrap();
                replacement_connections.push(framed);
            }
            let _ = reconnected_tx.send(());
            let _ = release_rx.await;
            drop(replacement_connections);
        });

        let pool = PriorityPool::connect(
            Arc::new(config),
            uuid::Uuid::new_v4(),
            &addr.to_string(),
            None,
            None,
        )
        .await
        .unwrap();

        tokio::time::timeout(Duration::from_secs(4), reconnected_rx)
            .await
            .expect("peer should accept all reconnect handshakes")
            .expect("reconnect notification sender should remain alive");

        let result = tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if pool.all_lanes_resolved().await == LaneOutcome::AllConnected {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(
            result.is_ok(),
            "all lanes should return to Connected after reconnect"
        );

        let _ = release_tx.send(());
        server_task.await.unwrap();
        pool.shutdown().await;
    }

    /// Connect to a test server, send Ping on each lane, verify Pong response.
    /// Validates the actor-based pool works end-to-end with real TCP connections.
    #[tokio::test]
    async fn pool_actor_send_and_fire() {
        let config = NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            ..NetConfig::default()
        };
        let registry = Arc::new(HandlerRegistry::new());
        registry.register(MsgType::Ping, Arc::new(EchoPingHandler));
        let server = Arc::new(RpcServer::new(
            config.clone(),
            uuid::Uuid::new_v4(),
            registry,
        ));
        let addr = server.start_and_get_addr().await.unwrap();

        let pool = PriorityPool::connect(
            Arc::new(config),
            uuid::Uuid::new_v4(),
            &addr.to_string(),
            None,
            None,
        )
        .await
        .unwrap();

        // Send (request/response) on each lane.
        for lane in [Lane::Raft, Lane::Data, Lane::Bulk] {
            let resp = pool
                .send(
                    Message::Ping {
                        nonce: 42,
                        sent_at: 0,
                    },
                    lane,
                )
                .await
                .unwrap();
            assert!(
                matches!(resp, Message::Pong { nonce: 42, .. }),
                "expected Pong {{ nonce: 42 }} on {lane:?}, got {resp:?}"
            );
        }

        // Fire (fire-and-forget) on each lane.
        for lane in [Lane::Raft, Lane::Data, Lane::Bulk] {
            pool.fire(
                Message::Ping {
                    nonce: 99,
                    sent_at: 0,
                },
                lane,
            )
            .await
            .unwrap();
        }

        // All lanes should be connected.
        assert_eq!(pool.all_lanes_resolved().await, LaneOutcome::AllConnected);

        pool.shutdown().await;
        server.shutdown(Duration::from_millis(50)).await;
    }

    #[test]
    fn lane_timeout_values() {
        assert_eq!(Lane::Raft.timeout(), Duration::from_secs(1));
        assert_eq!(Lane::Data.timeout(), Duration::from_secs(10));
        assert_eq!(Lane::Bulk.timeout(), Duration::from_secs(60));
    }

    /// Verify that `send` returns the correct error variants for non-Connected
    /// lane states, using actor-based approach.
    #[tokio::test]
    async fn send_returns_reconnecting_when_lane_not_connected() {
        // Spawn a lane actor in Reconnecting state.
        let handle = spawn_lane_actor(
            Lane::Raft,
            LaneState::Reconnecting {
                attempt: 1,
                exhaustion_count: 0,
            },
            |h| ActorReconnectContext {
                lane: Lane::Raft,
                config: Arc::new(NetConfig::default()),
                local_host_id: Uuid::new_v4(),
                peer_host: "127.0.0.1:9999".to_owned(),
                tls_connector: None,
                cancelled: h.cancel_token(),
                handle: h,
                task_pool: TaskPool::current("test-lane"),
            },
        );

        // Send via LaneHandle: should return Reconnecting.
        let result = handle
            .send(
                Message::Ping {
                    nonce: 1,
                    sent_at: 0,
                },
                None,
            )
            .await;
        assert!(
            matches!(result, Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::Reconnecting)),
            "expected Reconnecting, got {result:?}"
        );

        // Mark the lane as failed — should auto-recover to Reconnecting.
        handle.mark_failed(0);
        // Give the actor a moment to process the command.
        tokio::task::yield_now().await;

        // Next send should return Reconnecting (lanes never permanently fail).
        let result = handle
            .send(
                Message::Ping {
                    nonce: 2,
                    sent_at: 0,
                },
                None,
            )
            .await;
        assert!(
            matches!(result, Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::Reconnecting)),
            "expected Reconnecting after mark_failed (auto-recovery), got {result:?}"
        );

        handle.shutdown().await;
    }
}

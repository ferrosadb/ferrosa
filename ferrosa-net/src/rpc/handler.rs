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

// ferrosa-net/src/rpc/handler.rs
use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::RwLock;

use crate::codec::MsgType;
use crate::message::Message;
use crate::rpc::error_reply::RemoteFailureKind;

/// Peer identifier: (host_id, socket_addr).
pub type PeerId = (uuid::Uuid, std::net::SocketAddr);

/// What a handler did with one request.
#[derive(Debug)]
pub enum HandlerOutcome {
    /// Answer the requester with this message.
    Reply(Message),
    /// Nothing to send (fire-and-forget).
    NoReply,
    /// The request cannot be answered. The server logs it, counts it and,
    /// for a peer that advertised `CAP_RPC_ERROR_REPLY`, sends a typed error
    /// reply so the requester releases its stream slot at once instead of at
    /// its deadline.
    Fail {
        kind: RemoteFailureKind,
        detail: String,
    },
}

impl HandlerOutcome {
    pub fn fail(kind: RemoteFailureKind, detail: impl Into<String>) -> Self {
        Self::Fail {
            kind,
            detail: detail.into(),
        }
    }

    /// The `Option<Message>` view `RpcHandler::handle` returns. A failure has
    /// no message; the error reply only exists on the server dispatch path.
    pub fn into_reply(self) -> Option<Message> {
        match self {
            Self::Reply(msg) => Some(msg),
            Self::NoReply | Self::Fail { .. } => None,
        }
    }
}

/// Trait for handling incoming RPC messages.
#[async_trait::async_trait]
pub trait RpcHandler: Send + Sync {
    /// Handle a message from a peer. Returns None for fire-and-forget.
    async fn handle(&self, from: PeerId, msg: Message) -> Option<Message>;

    /// Handle a message and say why it could not be answered, if it could
    /// not. The server dispatches through this. The default wraps
    /// [`Self::handle`]; handlers whose failures the requester must hear
    /// about (the Raft handlers) override it.
    async fn handle_outcome(&self, from: PeerId, msg: Message) -> HandlerOutcome {
        match self.handle(from, msg).await {
            Some(reply) => HandlerOutcome::Reply(reply),
            None => HandlerOutcome::NoReply,
        }
    }
}

/// Registry mapping MsgType → handler.
///
/// Thread-safe for dynamic registration — handlers can be added after
/// the RPC server starts (e.g., when transitioning to pair mode).
pub struct HandlerRegistry {
    handlers: RwLock<HashMap<MsgType, Arc<dyn RpcHandler>>>,
}

impl Default for HandlerRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl HandlerRegistry {
    pub fn new() -> Self {
        Self {
            handlers: RwLock::new(HashMap::new()),
        }
    }

    /// Register a handler. Can be called at any time, including after
    /// the RPC server is running.
    pub fn register(&self, msg_type: MsgType, handler: Arc<dyn RpcHandler>) {
        self.handlers.write().insert(msg_type, handler);
    }

    /// Check if a handler is registered for the given message type.
    pub fn has_handler(&self, msg_type: MsgType) -> bool {
        self.handlers.read().contains_key(&msg_type)
    }

    pub async fn dispatch(&self, from: PeerId, msg_type: MsgType, msg: Message) -> Option<Message> {
        self.dispatch_outcome(from, msg_type, msg)
            .await
            .into_reply()
    }

    /// Dispatch to the registered handler's [`RpcHandler::handle_outcome`].
    pub async fn dispatch_outcome(
        &self,
        from: PeerId,
        msg_type: MsgType,
        msg: Message,
    ) -> HandlerOutcome {
        let msg = match msg {
            Message::MutationGroup(items) if msg_type == MsgType::MutationGroup => {
                let Some(handler) = self.handlers.read().get(&MsgType::MutationForward).cloned()
                else {
                    return Self::unregistered(MsgType::MutationForward);
                };
                // Poll every member before waiting for a missing schema. The
                // bounded join preserves positions without spawning per item.
                let outcomes = futures::future::join_all(
                    items
                        .into_iter()
                        .map(|item| handler.handle_outcome(from, Message::MutationForward(item))),
                )
                .await;
                let mut statuses = bytes::BytesMut::with_capacity(outcomes.len());
                for outcome in outcomes {
                    match outcome {
                        HandlerOutcome::Reply(Message::MutationAck(_)) => {
                            statuses.extend_from_slice(&[1])
                        }
                        HandlerOutcome::NoReply => statuses.extend_from_slice(&[0]),
                        HandlerOutcome::Fail { kind, detail } => {
                            statuses.extend_from_slice(&[2]);
                            if let Err(e) =
                                crate::rpc::error_reply::RpcErrorReply::new(kind, &detail)
                                    .encode(&mut statuses)
                            {
                                return HandlerOutcome::fail(
                                    RemoteFailureKind::ResponseEncodeFailed,
                                    e.to_string(),
                                );
                            }
                        }
                        HandlerOutcome::Reply(_) => {
                            return HandlerOutcome::fail(
                                RemoteFailureKind::HandlerFailed,
                                "unexpected mutation reply",
                            )
                        }
                    }
                }
                return HandlerOutcome::Reply(Message::MutationAck(statuses.freeze()));
            }
            other => other,
        };
        let handler = self.handlers.read().get(&msg_type).cloned();
        match handler {
            Some(handler) => handler.handle_outcome(from, msg).await,
            None => Self::unregistered(msg_type),
        }
    }

    /// A request for a type this node has not registered (yet).
    ///
    /// Handlers are registered as the node moves between modes, after the
    /// listener is already accepting, so a peer can reach this node while the
    /// handler it needs does not exist. That is "not ready", which the requester
    /// can retry, not "delivered": answering `NoReply` left the requester
    /// waiting out its lane timeout believing the request was in flight
    /// (t_107a4431). The server sends the typed error reply only to peers that
    /// advertise `CAP_RPC_ERROR_REPLY`; fire-and-forget frames get the log line.
    fn unregistered(msg_type: MsgType) -> HandlerOutcome {
        tracing::warn!(?msg_type, "no handler registered");
        HandlerOutcome::fail(
            RemoteFailureKind::NotReady,
            format!("no handler registered for {msg_type:?}"),
        )
    }
}

/// Handler for inbound Ping messages. Replies with Pong, stamping the local
/// wall-clock time as `ping_recv_at` and `sent_at`.
pub struct PingHandler;

#[async_trait::async_trait]
impl RpcHandler for PingHandler {
    async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
        let Message::Ping { nonce, .. } = msg else {
            return None;
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        Some(Message::Pong {
            nonce,
            ping_recv_at: now,
            sent_at: now,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_peer() -> PeerId {
        (uuid::Uuid::nil(), "127.0.0.1:1".parse().unwrap())
    }

    /// t_107a4431: a request for a type this node has not registered yet (it is
    /// still moving into the mode that owns the handler) used to be dropped
    /// with a WARN and `NoReply`, so the requester believed it was in flight
    /// and learned nothing until its lane timeout. It must be answered as
    /// retryable (`NotReady`), naming the type, so the sender can retry.
    #[tokio::test]
    async fn a_request_with_no_registered_handler_is_answered_not_ready() {
        let registry = HandlerRegistry::new();
        let outcome = registry
            .dispatch_outcome(
                test_peer(),
                MsgType::PairSchemaSync,
                Message::PairSchemaSync(bytes::Bytes::new()),
            )
            .await;
        match outcome {
            HandlerOutcome::Fail { kind, detail } => {
                assert_eq!(kind, RemoteFailureKind::NotReady);
                assert!(detail.contains("PairSchemaSync"), "{detail}");
            }
            other => panic!("expected a NotReady failure, got {other:?}"),
        }
    }

    /// Negative control for the test above: a registered handler still answers.
    #[tokio::test]
    async fn a_registered_handler_still_answers() {
        let registry = HandlerRegistry::new();
        registry.register(MsgType::Ping, Arc::new(PingHandler));
        let outcome = registry
            .dispatch_outcome(
                test_peer(),
                MsgType::Ping,
                Message::Ping {
                    nonce: 7,
                    sent_at: 0,
                },
            )
            .await;
        assert!(
            matches!(
                outcome,
                HandlerOutcome::Reply(Message::Pong { nonce: 7, .. })
            ),
            "{outcome:?}"
        );
    }

    #[tokio::test]
    async fn grouped_writes_ack_only_applied_items() {
        use bytes::{Bytes, BytesMut};
        struct Store(std::sync::Mutex<Vec<Bytes>>);
        #[async_trait::async_trait]
        impl RpcHandler for Store {
            async fn handle(&self, _: PeerId, msg: Message) -> Option<Message> {
                if let Message::MutationForward(b) = msg {
                    if b.as_ref() == b"fail" {
                        return None;
                    }
                    self.0.lock().unwrap().push(b);
                    return Some(Message::MutationAck(Bytes::new()));
                }
                None
            }
        }
        let r = HandlerRegistry::new();
        let store = Arc::new(Store(Default::default()));
        r.register(MsgType::MutationForward, store.clone());
        let peer = (uuid::Uuid::new_v4(), "127.0.0.1:7000".parse().unwrap());
        let mut buf = BytesMut::new();
        Message::MutationGroup(vec![
            Bytes::from_static(b"a"),
            Bytes::from_static(b"fail"),
            Bytes::from_static(b"z"),
        ])
        .encode(&mut buf)
        .unwrap();
        let mut wire = buf.freeze();
        for end in 0..wire.len() {
            assert!(Message::decode(MsgType::MutationGroup, &mut wire.slice(..end)).is_err());
        }
        let msg = Message::decode(MsgType::MutationGroup, &mut wire).unwrap();
        assert_eq!(
            r.dispatch(peer, MsgType::MutationGroup, msg).await,
            Some(Message::MutationAck(Bytes::from_static(&[1, 0, 1])))
        );
        assert_eq!(
            *store.0.lock().unwrap(),
            vec![Bytes::from_static(b"a"), Bytes::from_static(b"z")]
        );
    }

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

    #[tokio::test]
    async fn registry_dispatches_to_registered_handler() {
        let registry = HandlerRegistry::new();
        registry.register(MsgType::Ping, Arc::new(EchoPingHandler));

        let peer_id = (uuid::Uuid::new_v4(), "127.0.0.1:7000".parse().unwrap());
        let msg = Message::Ping {
            nonce: 42,
            sent_at: 0,
        };
        let response = registry.dispatch(peer_id, MsgType::Ping, msg).await;
        assert!(matches!(response, Some(Message::Pong { nonce: 42, .. })));
    }

    #[tokio::test]
    async fn registry_returns_none_for_unregistered_type() {
        let registry = HandlerRegistry::new();
        let peer_id = (uuid::Uuid::new_v4(), "127.0.0.1:7000".parse().unwrap());
        let msg = Message::Ping {
            nonce: 1,
            sent_at: 0,
        };
        let response = registry.dispatch(peer_id, MsgType::Ping, msg).await;
        assert!(response.is_none());
    }

    /// Regression test for BUG-RAFT-HANDLER-RACE.
    ///
    /// Simulates the cluster formation race: RaftVote messages arrive at a peer
    /// before its Raft handlers are registered (because handler registration
    /// happens asynchronously in spawn_tracked, after the mode transition).
    ///
    /// The test proves the bug exists: dispatch returns None for RaftVote when
    /// handlers haven't been registered yet, causing the sender to time out.
    /// Once fixed, this test should be updated to assert the message is handled.
    #[tokio::test]
    async fn raft_vote_dropped_when_handler_not_yet_registered() {
        // Simulate: node just transitioned to Cluster mode, but spawn_tracked
        // hasn't registered RaftVoteHandler yet.
        let registry = Arc::new(HandlerRegistry::new());
        let peer_id = (uuid::Uuid::new_v4(), "127.0.0.1:7000".parse().unwrap());

        // RaftVote arrives immediately after mode transition — before handler registration
        let vote_msg = Message::RaftVote(bytes::Bytes::from_static(b"vote-request-payload"));
        let response = registry
            .dispatch(peer_id, MsgType::RaftVote, vote_msg)
            .await;

        // There is still no response message: no handler exists. Since
        // t_107a4431 the server no longer leaves the sender to time out: the
        // dispatch outcome is a `NotReady` failure, sent as a typed error reply
        // (see `a_request_with_no_registered_handler_is_answered_not_ready`).
        assert!(
            response.is_none(),
            "a missing handler produces no response message"
        );
        let outcome = registry
            .dispatch_outcome(
                peer_id,
                MsgType::RaftVote,
                Message::RaftVote(bytes::Bytes::from_static(b"vote-request-payload")),
            )
            .await;
        assert!(
            matches!(
                outcome,
                HandlerOutcome::Fail {
                    kind: RemoteFailureKind::NotReady,
                    ..
                }
            ),
            "{outcome:?}"
        );

        // Simulate: spawn_tracked eventually completes and registers the handler
        let registry_clone = registry.clone();
        let handler_registered = tokio::spawn(async move {
            // Artificial delay simulating FerrosRaft::new()
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            registry_clone.register(MsgType::RaftVote, Arc::new(EchoPingHandler));
        });
        handler_registered.await.unwrap();

        // After registration, votes work — but any votes sent during the window were lost
        assert!(registry.has_handler(MsgType::RaftVote));
    }
}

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

use std::sync::Arc;

use arc_swap::ArcSwap;
use bytes::Bytes;
use ferrosa_net::message::Message;
use ferrosa_net::rpc::handler::{PeerId, RpcHandler};

use ferrosa_storage::Mutation;

use crate::pair::coordinator::{decode_batch_with_layouts, PairCoordinator};
use crate::pair::PairRole;

/// Handles incoming PairWriteForward messages.
///
/// Primary: applies locally + replicates to secondary, then ACKs.
/// Secondary: applies locally, then ACKs (no further replication).
pub struct PairWriteForwardHandler {
    role: Arc<ArcSwap<PairRole>>,
    coordinator: Arc<PairCoordinator>,
}

impl PairWriteForwardHandler {
    pub fn new(role: Arc<ArcSwap<PairRole>>, coordinator: Arc<PairCoordinator>) -> Self {
        Self { role, coordinator }
    }
}

#[async_trait::async_trait]
impl RpcHandler for PairWriteForwardHandler {
    async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
        let body = match msg {
            Message::PairWriteForward(b) => b,
            _ => return None,
        };

        let received = match Mutation::deserialize_with_layout(&body, None) {
            Ok(received) => received,
            Err(e) => {
                tracing::error!("failed to decode PairWriteForward: {e}");
                return None;
            }
        };
        let mutation = match self.coordinator.map_received(vec![received]).await {
            Ok(mut mapped) => mapped.pop()?,
            Err(e) => {
                tracing::error!("PairWriteForward refused, not sending ACK: {e}");
                return None;
            }
        };

        let result = match **self.role.load() {
            PairRole::Primary => {
                // Forwarded write from the secondary: apply here and replicate
                // it back concurrently, as `coordinate_write_with` does; the
                // ACK still waits for both.
                let (local, replica) = tokio::join!(
                    self.coordinator.apply_locally_async(mutation.clone(), None),
                    self.coordinator.replicate_to_peer(&mutation)
                );
                if let Err(e) = local {
                    tracing::error!("failed to apply forwarded write: {e}");
                    return None;
                }
                replica
            }
            PairRole::Secondary => {
                // Replicated write from primary: apply locally only
                self.coordinator.apply_locally_async(mutation, None).await
            }
        };

        match result {
            Ok(()) => Some(Message::PairWriteAck(Bytes::new())),
            Err(e) => {
                tracing::error!("PairWriteForward handler failed: {e}");
                None
            }
        }
    }
}

/// Handles incoming `PairBatchForward` messages: one atomic batch per message.
///
/// Primary: a batch the secondary forwarded. Applies it atomically with one
/// sync and replicates the same encoded batch back, concurrently, then ACKs.
/// Secondary: a batch the primary replicated. Applies it atomically with one
/// sync, then ACKs. Either way the node never holds part of the batch.
pub struct PairBatchForwardHandler {
    role: Arc<ArcSwap<PairRole>>,
    coordinator: Arc<PairCoordinator>,
}

impl PairBatchForwardHandler {
    pub fn new(role: Arc<ArcSwap<PairRole>>, coordinator: Arc<PairCoordinator>) -> Self {
        Self { role, coordinator }
    }
}

#[async_trait::async_trait]
impl RpcHandler for PairBatchForwardHandler {
    async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
        let body = match msg {
            Message::PairBatchForward(b) => b,
            _ => return None,
        };
        let (_batch_id, received) = match decode_batch_with_layouts(&body) {
            Ok(decoded) => decoded,
            Err(e) => {
                tracing::error!("failed to decode PairBatchForward: {e}");
                return None;
            }
        };
        let mutations = match self.coordinator.map_received(received).await {
            Ok(mapped) => mapped,
            Err(e) => {
                tracing::error!("PairBatchForward refused, not sending ACK: {e}");
                return None;
            }
        };

        let result = match **self.role.load() {
            PairRole::Primary => {
                let (local, replica) = tokio::join!(
                    self.coordinator.apply_batch_locally_async(mutations, None),
                    self.coordinator.replicate_batch_to_peer(body)
                );
                local.and(replica)
            }
            PairRole::Secondary => self
                .coordinator
                .apply_batch_locally_async(mutations, None)
                .await
                .map(drop),
        };

        match result {
            Ok(()) => Some(Message::PairBatchAck(Bytes::new())),
            Err(e) => {
                tracing::error!("PairBatchForward handler failed: {e}");
                None
            }
        }
    }
}

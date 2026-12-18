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

//! Transport seam for the Accord coordinator driver (Phase 2).
//!
//! The driver's only network dependency is "send a [`Message`] to a peer
//! `host_id` on a [`Lane`] and await the response message". Abstracting that
//! behind [`AccordTransport`] lets tests inject a mock that returns controllable
//! per-node responses, so the multi-node Commit/Apply per-shard quorum logic can
//! be exercised deterministically without a real network. [`PeerManager`] is the
//! production implementation — a thin forward to its inherent `send`.

use async_trait::async_trait;
use ferrosa_net::codec::Lane;
use ferrosa_net::message::Message;
use ferrosa_net::peer::PeerManager;

/// Request/response transport used by the Accord coordinator driver.
#[async_trait]
pub trait AccordTransport: Send + Sync {
    /// Send `msg` to `host_id` on `lane`, awaiting the peer's response message.
    async fn send(
        &self,
        host_id: uuid::Uuid,
        msg: Message,
        lane: Lane,
    ) -> ferrosa_net::error::Result<Message>;

    /// Whether `host_id` advertised [`ferrosa_net::handshake::CAP_ACCORD_CAPNP`],
    /// i.e. decodes the Cap'n Proto `AccordApplyV2Capnp` body.
    ///
    /// Defaults to `false`: a transport that cannot positively confirm the peer's
    /// capability must fall back to the bincode `AccordApplyV2` frame. Sending the
    /// Cap'n Proto type to a peer that does not know the type byte drops the whole
    /// internode connection — a rolled-back (version-skewed) peer must still be sent
    /// a frame it can decode.
    async fn supports_accord_capnp(&self, _host_id: uuid::Uuid) -> bool {
        false
    }

    /// Whether `host_id` advertised
    /// [`ferrosa_net::handshake::CAP_ACCORD_APPLY_REGION`], i.e. decodes the
    /// region-REFERENCE `AccordApplyV2Region` body.
    ///
    /// Defaults to `false`: a transport that cannot positively confirm the peer's
    /// capability must fall back to the inline `AccordApplyV2Capnp` (or bincode
    /// `AccordApplyV2`) frame. Sending the region type to a peer that does not know
    /// the type byte drops the whole internode connection.
    async fn supports_accord_apply_region(&self, _host_id: uuid::Uuid) -> bool {
        false
    }

    /// Whether `host_id` advertised
    /// [`ferrosa_net::handshake::CAP_ACCORD_APPLY_REGION_COMPRESSED`], i.e. decodes a
    /// COMPRESSED region body.
    ///
    /// Gated SEPARATELY from the region bit so that enabling
    /// `FERROSA_ACCORD_COMPRESSION` can never send a compressed body to a peer that
    /// understands only the uncompressed region form. Defaults to `false`.
    async fn supports_accord_apply_region_compressed(&self, _host_id: uuid::Uuid) -> bool {
        false
    }

    /// Whether `host_id` advertised
    /// [`ferrosa_net::handshake::CAP_ACCORD_DEADLINE`], i.e. honours a write
    /// deadline. `None` when its capabilities are not known yet.
    ///
    /// Defaults to `Some(false)`: a transport that cannot answer makes every
    /// deadline refused, never ignored.
    async fn supports_accord_deadline(&self, _host_id: uuid::Uuid) -> Option<bool> {
        Some(false)
    }

    /// Send `msg` to `host_id` on `lane` with an EXPLICIT response timeout, awaiting the
    /// peer's reply.
    ///
    /// The timeout is a parameter so a caller can bound a phase by its OWN configured
    /// bound instead of the lane's hard-coded default. The Apply fan-out passes the
    /// operator-tunable transaction bound here, so `FERROSA_ACCORD_TXN_TIMEOUT_SECS`
    /// governs the very bound the abandon message names — otherwise the knob and the
    /// message both claim to govern a wait the fixed [`Lane::Data`] timeout actually ends.
    ///
    /// Defaults to [`Self::send`] (the lane's default timeout) so a transport that cannot
    /// override a timeout behaves exactly as before.
    async fn send_with_timeout(
        &self,
        host_id: uuid::Uuid,
        msg: Message,
        lane: Lane,
        timeout: std::time::Duration,
    ) -> ferrosa_net::error::Result<Message> {
        let _ = timeout;
        self.send(host_id, msg, lane).await
    }
}

#[async_trait]
impl AccordTransport for PeerManager {
    async fn send(
        &self,
        host_id: uuid::Uuid,
        msg: Message,
        lane: Lane,
    ) -> ferrosa_net::error::Result<Message> {
        // Forward to the inherent method (this trait impl only adds the dyn seam).
        PeerManager::send(self, host_id, msg, lane).await
    }

    async fn supports_accord_capnp(&self, host_id: uuid::Uuid) -> bool {
        self.peer_capabilities(host_id)
            .await
            .is_some_and(|caps| caps & ferrosa_net::handshake::CAP_ACCORD_CAPNP != 0)
    }

    async fn supports_accord_apply_region(&self, host_id: uuid::Uuid) -> bool {
        self.peer_capabilities(host_id)
            .await
            .is_some_and(|caps| caps & ferrosa_net::handshake::CAP_ACCORD_APPLY_REGION != 0)
    }

    async fn supports_accord_deadline(&self, host_id: uuid::Uuid) -> Option<bool> {
        self.peer_capabilities(host_id)
            .await
            .map(|caps| caps & ferrosa_net::handshake::CAP_ACCORD_DEADLINE != 0)
    }

    async fn supports_accord_apply_region_compressed(&self, host_id: uuid::Uuid) -> bool {
        self.peer_capabilities(host_id).await.is_some_and(|caps| {
            caps & ferrosa_net::handshake::CAP_ACCORD_APPLY_REGION_COMPRESSED != 0
        })
    }

    async fn send_with_timeout(
        &self,
        host_id: uuid::Uuid,
        msg: Message,
        lane: Lane,
        timeout: std::time::Duration,
    ) -> ferrosa_net::error::Result<Message> {
        // Forward to the inherent method (this trait impl only adds the dyn seam).
        PeerManager::send_with_timeout(self, host_id, msg, lane, timeout).await
    }
}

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

use bytes::BytesMut;
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use tokio_util::codec::Framed;
use uuid::Uuid;

use crate::codec::{Frame, FrameHeader, InternodeCodec, Lane, MsgType};
use crate::config::NetConfig;
use crate::error::{NetError, Result};
use crate::message::Message;

type HmacSha256 = Hmac<Sha256>;

/// Current protocol version.
pub const PROTOCOL_VERSION: u8 = 1;

// Capability bits, carried as a trailing `u32` on Handshake and HandshakeAck.
// A peer built before capabilities sends none (read as 0) and ignores ours.

/// Capability bit: the initiator understands error-reply frames
/// ([`crate::codec::FLAG_RPC_ERROR`]). A server sends one only to an initiator
/// that advertised this bit; an older initiator would misread the frame (an
/// opaque body decodes as the request type) or, for an unknown message type,
/// drop the whole connection.
pub const CAP_RPC_ERROR_REPLY: u32 = 1 << 0;

/// The node serves `MsgType::ResultCursorPage`: it can return the next page of
/// a CQL result cursor parked on it. A peer without the bit must never be sent
/// that type — an unknown type byte drops the whole internode connection.
pub const CAP_RESULT_CURSOR_PAGE: u32 = 1 << 1;

/// The node serves `MsgType::PairDissolve`: phase 1 of the operator downgrade
/// from cluster to pair (t_47bbeb66). A peer without the bit must never be
/// sent that type, and the downgrade is refused instead.
pub const CAP_PAIR_DISSOLVE: u32 = 1 << 2;

/// The node decodes `MsgType::AccordApplyV2Capnp`: a multi-key Accord Apply whose
/// body is a Cap'n Proto `accord.applyV2` frame rather than the bincode
/// `ApplyV2Payload`. The coordinator sends that type ONLY to a peer that advertised
/// this bit — a peer without it is sent the bincode `AccordApplyV2` it already
/// understands, and an unknown type byte would otherwise drop the whole connection.
pub const CAP_ACCORD_CAPNP: u32 = 1 << 3;

/// The node decodes `MsgType::AccordApplyV2Region`: a multi-key Accord Apply whose
/// body is a Cap'n Proto `accord.applyV2Region` HEADER followed by ONE contiguous
/// region of write-set payload bytes addressed by (offset, length). The coordinator
/// sends that type ONLY to a peer that advertised this bit — a peer without it is
/// sent the capnp-inline `AccordApplyV2Capnp` (or the bincode `AccordApplyV2`) frame
/// it already understands, and an unknown type byte would otherwise drop the whole
/// connection.
pub const CAP_ACCORD_APPLY_REGION: u32 = 1 << 4;

/// The node decodes a region-REFERENCE Apply whose region is COMPRESSED (header
/// `compression` tag 1..=3). The coordinator applies the configured
/// `FERROSA_ACCORD_COMPRESSION` codec to the region ONLY to a peer that advertised this
/// bit; a peer without it gets the uncompressed region (or the inline capnp / bincode
/// frame). A build that advertises the bit supports every codec in the dependency set
/// (`lz4`/`snappy`/`zstd`), so the effective codec is the configured one; when the
/// handshake's per-codec `chosenCompression` list is exposed per peer, this bit becomes
/// the coarse gate over a finer intersection.
pub const CAP_ACCORD_APPLY_REGION_COMPRESSED: u32 = 1 << 5;

/// The node decodes the Cap'n Proto `ForwardedRaftCommand` frame a non-leader
/// sends the Raft leader inside `Message::ClusterMembershipForward` on
/// `Lane::Data` (`ferrosa_cluster::raft_forward_codec`). The body keeps the same
/// message kind either way; the frame is told from the shipped bincode body by a
/// versioned magic prefix, so a sender chooses capnp ONLY for a peer that
/// advertised this bit. A peer without it is sent the bincode body it already
/// understands — a peer on the previous build would fail-loud refuse the frame.
pub const CAP_RAFT_SCHEMA_CAPNP: u32 = 1 << 7;

/// Versioned, peer-bound pair ownership transfer with receiver challenges.
pub const CAP_PAIR_AUTHORITY: u32 = 1 << 8;

/// The node serves `MsgType::PurgedReadRequest`: a whole-partition full read
/// whose answer leaves out what the replica's own compaction would drop, and
/// reports the newest timestamp it left out (CL-82). A coordinator sends it
/// ONLY to a peer that advertised this bit; a peer without it is sent the
/// plain `ReadRequest` and answers with everything it holds, which is always
/// correct, only larger. An unknown type byte would otherwise drop the whole
/// connection.
pub const CAP_PURGED_READ: u32 = 1 << 9;

/// The node serves `MsgType::IndexReadInPartitionStreamRequest`: a keyed
/// secondary-index read streamed back in `RangeReadStream*` frames. A
/// coordinator sends it ONLY to a peer that advertised this bit; a peer
/// without it is served through the requests it already understands (see
/// `ferrosa_cluster`'s keyed index stream), because an unknown type byte
/// would drop the whole connection.
pub const CAP_INDEX_PARTITION_STREAM: u32 = 1 << 10;

/// The node serves `MsgType::RaftRepairSnapshotRequest`: it hands a
/// quarantined peer a committed snapshot covering that peer's repair target,
/// building a newer one when its current snapshot is too old. A peer without
/// the bit is never asked; an unknown type byte would drop the connection.
pub const CAP_RAFT_REPAIR_SNAPSHOT: u32 = 1 << 11;

/// The node serves the scored full-text search message pair: results carry
/// BM25 scores and are returned in deterministic score order. A peer without
/// this bit must not be sent `FulltextSearchScoredRequest`.
pub const CAP_FULLTEXT_SCORED: u32 = 1 << 12;

/// The node reads `fnf` data files (ADR-022). A table is created as or
/// altered to `sstable_format = 'fnf'` only when every other node of the
/// cluster advertises this bit: a build without it reads an `fnf` file as
/// BTI and fails.
pub const CAP_FNF_READ: u32 = 1 << 13;

/// Can validate an ordered scoped vector result by digest.
pub const CAP_SCOPED_ANN_DIGEST: u32 = 1 << 24;

/// Every capability this build understands, advertised in its Handshake and
/// HandshakeAck.
pub const LOCAL_CAPABILITIES: u32 = CAP_PAIR_AUTHORITY
    | CAP_RAFT_REPAIR_SNAPSHOT
    | CAP_PURGED_READ
    | CAP_INDEX_PARTITION_STREAM
    | CAP_RPC_ERROR_REPLY
    | CAP_RESULT_CURSOR_PAGE
    | CAP_PAIR_DISSOLVE
    | CAP_ACCORD_CAPNP
    | CAP_ACCORD_APPLY_REGION
    | CAP_ACCORD_APPLY_REGION_COMPRESSED
    | CAP_RAFT_SCHEMA_CAPNP
    | CAP_FULLTEXT_SCORED
    | CAP_FNF_READ
    | CAP_MUTATION_GROUP
    | CAP_RAFT_SCHEMA_CHAR_WIDTH
    | CAP_CLUSTERING_ORDER_V2
    | CAP_SCHEMA_DROP_RECORD
    | CAP_ACCORD_DEADLINE
    | CAP_SCHEMA_APPLIED
    | CAP_PRIVATE_CREATE
    | CAP_CREATE_RECOVERY
    | CAP_SCOPED_ANN_DIGEST;

/// Can apply bounded groups and return one status byte per mutation.
pub const CAP_MUTATION_GROUP: u32 = 1 << 14;

/// The node's `ForwardedRaftCommand` reader reads `FwdColumnMetadata.charWidth`
/// (`ColumnMetadata::char_width`, a PostgreSQL `char(n)` width).
///
/// v0.41.4 and v0.41.5 advertise [`CAP_RAFT_SCHEMA_CAPNP`] without this bit.
/// Their frame has no width field, and a Cap'n Proto reader ignores a field it
/// does not know, so a width sent to them in the frame would be committed as
/// `None` with no error. A follower therefore sends a command that carries a
/// width as a frame ONLY to a leader with this bit, and as bincode otherwise,
/// where the width forces a layout v0.41.4 refuses by name
/// (`ferrosa_cluster::raft_forward_encoding`). Bit 6 is not reused: it was
/// `CAP_JSONB_V1`, which older builds may still advertise.
pub const CAP_RAFT_SCHEMA_CHAR_WIDTH: u32 = 1 << 15;

/// The node merges replica rows in TYPED clustering order (clustering-order
/// version 2: `ferrosa_common::ClusteringComparator`), and accepts a streamed
/// range read whose fragments are in that order.
///
/// 0.38.10 (what ferrosa-installer 0.8.5 ships) and every build before
/// clustering-order version 2 order a partition's rows by their RAW BYTES and
/// merge replica streams that way, so equal keys from a typed-order replica
/// never meet and come back twice (t_f8252859). A replica answering a streamed
/// range read from a requester WITHOUT this bit therefore sends each partition
/// in raw byte order (`ferrosa_cluster::coordinator::stream_request_handler`).
/// An unknown requester is treated as lacking it. Appended after
/// [`CAP_RAFT_SCHEMA_CHAR_WIDTH`]; never renumber.
pub const CAP_CLUSTERING_ORDER_V2: u32 = 1 << 16;

/// The node serves `MsgType::SchemaDropRecordRequest`: whether it recorded a
/// DROP of a type, index or function (`ferrosa_cluster::raft::drop_record`). A
/// peer without the bit is never asked, and the asker treats it as unable to
/// say, never as "no". Appended; never renumber.
pub const CAP_SCHEMA_DROP_RECORD: u32 = 1 << 17;

/// The node serves `MsgType::AccordDeadline`: the PreAccept, Accept or Commit
/// of a conditional write that carries `USING DEADLINE`. A build without it
/// would vote without looking at the deadline, so a coordinator refuses the
/// statement while any peer lacks the bit. The deadline never travels in a
/// frame an older build can decode. Appended; never renumber.
pub const CAP_ACCORD_DEADLINE: u32 = 1 << 18;

/// The node serves `MsgType::SchemaAppliedRequest`: it answers once it has
/// applied a committed DDL (`ferrosa_cluster::raft::schema_applied`). A peer
/// without the bit is never asked, a DDL does not wait for it, and the leader
/// logs that voter as "not confirmed". Bits 18 to 20 are left to other open
/// branches (t_3c5eef9f); never renumber.
pub const CAP_SCHEMA_APPLIED: u32 = 1 << 21;
/// Understands private transactional CREATE entries in the Raft schema log.
pub const CAP_PRIVATE_CREATE: u32 = 1 << 22;
/// Understands the fenced recovery phases on transactional CREATE.
pub const CAP_CREATE_RECOVERY: u32 = 1 << 23;

/// Peer metadata learned from a completed handshake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandshakePeer {
    /// The peer's stable host UUID.
    pub host_id: Uuid,
    /// The peer's advertised CQL broadcast address (host:port), if any.
    pub cql_broadcast: Option<String>,
    /// The peer's advertised internode broadcast hostname (host:port), if any.
    /// When present, this is the re-resolvable target stored in `NodeInfo.addr`.
    pub internode_broadcast: Option<String>,
    /// Capability bits the peer advertised (`CAP_*`), 0 for a peer that
    /// predates them. Learned on both sides: from the Handshake when accepting,
    /// from the HandshakeAck when initiating.
    pub capabilities: u32,
    /// The peer's advertised data center, if it announced one. `None` means
    /// the peer did not advertise a DC (an older peer, or none configured);
    /// callers must treat that as "same DC as local" — the behaviour before
    /// DC advertisement existed, so a rolling upgrade does not reclassify
    /// live peers.
    pub data_center: Option<String>,
    /// The peer's advertised rack, if it announced one. `None` = not
    /// advertised; see [`Self::data_center`].
    pub rack: Option<String>,
}

/// Compute PSK auth token: HMAC-SHA256(key=psk, data=cluster_name|host_id|nonce).
pub fn compute_auth_token(cluster_name: &str, host_id: &Uuid, nonce: u64, psk: &str) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(psk.as_bytes()).expect("HMAC accepts any key length");
    mac.update(cluster_name.as_bytes());
    mac.update(host_id.as_bytes());
    mac.update(&nonce.to_be_bytes());
    mac.finalize().into_bytes().to_vec()
}

/// Verify a received auth token using the HMAC crate's constant-time verification.
pub fn verify_auth_token(
    cluster_name: &str,
    host_id: &Uuid,
    nonce: u64,
    psk: &str,
    token: &[u8],
) -> bool {
    let mut mac = HmacSha256::new_from_slice(psk.as_bytes()).expect("HMAC accepts any key length");
    mac.update(cluster_name.as_bytes());
    mac.update(host_id.as_bytes());
    mac.update(&nonce.to_be_bytes());
    mac.verify_slice(token).is_ok()
}

/// Run initiator side of handshake over a framed connection.
///
/// Returns the peer's [`HandshakePeer`] metadata on success.
pub async fn initiate_handshake<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    framed: &mut Framed<T, InternodeCodec>,
    config: &NetConfig,
    local_host_id: Uuid,
) -> Result<HandshakePeer> {
    use futures::{SinkExt, StreamExt};

    let nonce: u64 = rand::random();
    let auth_token = match &config.psk {
        Some(psk) => {
            let hmac = compute_auth_token(&config.cluster_name, &local_host_id, nonce, psk);
            let mut token = nonce.to_be_bytes().to_vec();
            token.extend_from_slice(&hmac);
            token
        }
        None => vec![],
    };

    let handshake = Message::Handshake {
        cluster_name: config.cluster_name.clone(),
        host_id: local_host_id,
        protocol_version: PROTOCOL_VERSION,
        supported_compression: vec![0],
        auth_token,
        cql_broadcast: config.cql_broadcast.clone(),
        internode_broadcast: config.internode_broadcast.clone(),
        capabilities: config.advertised_capabilities,
        data_center: advertised(config.data_center.as_str()),
        rack: advertised(config.rack.as_str()),
    };
    let mut body = BytesMut::new();
    handshake.encode(&mut body)?;
    let frame = Frame {
        header: FrameHeader::new(
            MsgType::Handshake,
            Lane::Raft,
            0,
            u32::try_from(body.len())
                .map_err(|_| NetError::Protocol("handshake body exceeds u32::MAX".into()))?,
        ),
        body: body.freeze(),
    };
    framed.send(frame).await?;

    let ack_frame = framed
        .next()
        .await
        .ok_or_else(|| NetError::HandshakeFailed("connection closed".into()))??;
    let ack = Message::decode(ack_frame.header.msg_type, &mut ack_frame.body.clone())?;

    match ack {
        Message::HandshakeAck {
            host_id,
            accepted,
            reason,
            cql_broadcast,
            internode_broadcast,
            capabilities,
            data_center,
            rack,
            ..
        } => {
            if accepted {
                Ok(HandshakePeer {
                    host_id,
                    cql_broadcast,
                    internode_broadcast,
                    capabilities,
                    data_center,
                    rack,
                })
            } else {
                Err(NetError::HandshakeFailed(reason))
            }
        }
        _ => Err(NetError::Protocol("expected HandshakeAck".into())),
    }
}

/// Run acceptor side of handshake over a framed connection.
///
/// Returns the peer's [`HandshakePeer`] metadata on success.
pub async fn accept_handshake<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    framed: &mut Framed<T, InternodeCodec>,
    config: &NetConfig,
    local_host_id: Uuid,
) -> Result<HandshakePeer> {
    use futures::StreamExt;

    let hs_frame = framed
        .next()
        .await
        .ok_or_else(|| NetError::HandshakeFailed("connection closed".into()))??;
    let hs = Message::decode(hs_frame.header.msg_type, &mut hs_frame.body.clone())?;

    let (
        peer_host_id,
        peer_cluster,
        peer_version,
        peer_token,
        peer_cql_broadcast,
        peer_internode_broadcast,
        peer_capabilities,
        peer_data_center,
        peer_rack,
    ) = match hs {
        Message::Handshake {
            cluster_name,
            host_id,
            protocol_version,
            auth_token,
            cql_broadcast,
            internode_broadcast,
            capabilities,
            data_center,
            rack,
            ..
        } => (
            host_id,
            cluster_name,
            protocol_version,
            auth_token,
            cql_broadcast,
            internode_broadcast,
            capabilities,
            data_center,
            rack,
        ),
        _ => return Err(NetError::Protocol("expected Handshake".into())),
    };

    if peer_cluster != config.cluster_name {
        let reason = format!(
            "cluster mismatch: expected '{}', got '{}'",
            config.cluster_name, peer_cluster
        );
        send_handshake_ack(framed, local_host_id, false, &reason, config).await?;
        return Err(NetError::HandshakeFailed(reason));
    }

    if peer_version != PROTOCOL_VERSION {
        let reason = format!("unsupported protocol version: {}", peer_version);
        send_handshake_ack(framed, local_host_id, false, &reason, config).await?;
        return Err(NetError::HandshakeFailed(reason));
    }

    if let Some(psk) = &config.psk {
        if peer_token.len() < 40 {
            let reason = "auth token too short".to_string();
            send_handshake_ack(framed, local_host_id, false, &reason, config).await?;
            return Err(NetError::HandshakeFailed(reason));
        }
        let nonce = u64::from_be_bytes(peer_token[..8].try_into().unwrap());
        if !verify_auth_token(
            &config.cluster_name,
            &peer_host_id,
            nonce,
            psk,
            &peer_token[8..],
        ) {
            let reason = "PSK authentication failed".to_string();
            send_handshake_ack(framed, local_host_id, false, &reason, config).await?;
            return Err(NetError::HandshakeFailed(reason));
        }
    }

    send_handshake_ack(framed, local_host_id, true, "", config).await?;
    Ok(HandshakePeer {
        host_id: peer_host_id,
        cql_broadcast: peer_cql_broadcast,
        internode_broadcast: peer_internode_broadcast,
        capabilities: peer_capabilities,
        data_center: peer_data_center,
        rack: peer_rack,
    })
}

/// `Some(text)` when the node has a non-empty value to advertise, else `None`.
///
/// An empty DC/rack is "unset", not a real topology name: announcing `""`
/// would let a peer record the empty string as a DC name, which is neither
/// "known" nor "absent" and would make it a permanent member of a DC that
/// cannot exist. `None` keeps it on the pre-advertisement path (treated as
/// local), which is what an operator who set no DC gets today.
fn advertised(value: &str) -> Option<String> {
    (!value.is_empty()).then(|| value.to_string())
}

async fn send_handshake_ack<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    framed: &mut Framed<T, InternodeCodec>,
    host_id: Uuid,
    accepted: bool,
    reason: &str,
    config: &NetConfig,
) -> Result<()> {
    use futures::SinkExt;
    let ack = Message::HandshakeAck {
        host_id,
        protocol_version: PROTOCOL_VERSION,
        chosen_compression: 0,
        accepted,
        reason: reason.to_string(),
        cql_broadcast: config.cql_broadcast.clone(),
        internode_broadcast: config.internode_broadcast.clone(),
        capabilities: config.advertised_capabilities,
        data_center: advertised(config.data_center.as_str()),
        rack: advertised(config.rack.as_str()),
    };
    let mut body = BytesMut::new();
    ack.encode(&mut body)?;
    let frame = Frame {
        header: FrameHeader::new(
            MsgType::HandshakeAck,
            Lane::Raft,
            0,
            u32::try_from(body.len())
                .map_err(|_| NetError::Protocol("handshake ack body exceeds u32::MAX".into()))?,
        ),
        body: body.freeze(),
    };
    framed.send(frame).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::NetErrorKind;
    use tokio::io::duplex;
    use tokio_util::codec::Framed;

    use crate::codec::InternodeCodec;
    use crate::config::NetConfig;

    /// Capability bits are a shipped contract. The char_width bit is new in
    /// this build, must not collide with any bit a shipped build advertises
    /// (including the retired `CAP_JSONB_V1`, bit 6), and is advertised.
    #[test]
    fn the_char_width_capability_bit_is_pinned_and_advertised() {
        assert_eq!(CAP_RAFT_SCHEMA_CHAR_WIDTH, 1 << 15);
        assert_eq!(CAP_RAFT_SCHEMA_CAPNP, 1 << 7);
        let retired_jsonb_v1 = 1 << 6;
        let other_bits = (LOCAL_CAPABILITIES & !CAP_RAFT_SCHEMA_CHAR_WIDTH) | retired_jsonb_v1;
        assert_eq!(other_bits & CAP_RAFT_SCHEMA_CHAR_WIDTH, 0);
        assert_ne!(LOCAL_CAPABILITIES & CAP_RAFT_SCHEMA_CHAR_WIDTH, 0);
        assert_ne!(LOCAL_CAPABILITIES & CAP_RAFT_SCHEMA_CAPNP, 0);
    }

    /// The deadline bit is a shipped contract: a collision with a bit an older
    /// build advertises would make it look able to honour a deadline.
    #[test]
    fn the_accord_deadline_bit_is_pinned_and_advertised() {
        assert_eq!(CAP_ACCORD_DEADLINE, 1 << 18);
        let other_bits = (LOCAL_CAPABILITIES & !CAP_ACCORD_DEADLINE) | (1 << 6);
        assert_eq!(other_bits & CAP_ACCORD_DEADLINE, 0);
        assert_ne!(LOCAL_CAPABILITIES & CAP_ACCORD_DEADLINE, 0);
    }

    /// The clustering-order-v2 bit (t_f8252859) is appended after the
    /// char_width bit, collides with no other advertised bit, and is
    /// advertised: a replica streams raw byte order to any peer without it.
    #[test]
    fn the_clustering_order_v2_bit_is_pinned_and_advertised() {
        assert_eq!(CAP_CLUSTERING_ORDER_V2, 1 << 16);
        let other_bits = (LOCAL_CAPABILITIES & !CAP_CLUSTERING_ORDER_V2) | (1 << 6);
        assert_eq!(other_bits & CAP_CLUSTERING_ORDER_V2, 0);
        assert_ne!(LOCAL_CAPABILITIES & CAP_CLUSTERING_ORDER_V2, 0);
    }

    /// The schema-applied bit (t_3c5eef9f) collides with no other advertised bit
    /// and is advertised: a DDL waits only for voters that have it.
    #[test]
    fn the_schema_applied_bit_is_pinned_and_advertised() {
        assert_eq!(CAP_SCHEMA_APPLIED, 1 << 21);
        let other_bits = (LOCAL_CAPABILITIES & !CAP_SCHEMA_APPLIED) | (1 << 6);
        assert_eq!(other_bits & CAP_SCHEMA_APPLIED, 0);
        assert_ne!(LOCAL_CAPABILITIES & CAP_SCHEMA_APPLIED, 0);
    }

    fn test_config(cluster: &str, psk: Option<&str>) -> NetConfig {
        NetConfig {
            cluster_name: cluster.to_string(),
            psk: psk.map(|s| s.to_string()),
            ..NetConfig::default()
        }
    }

    #[tokio::test]
    async fn handshake_success_with_psk() {
        let (client_io, server_io) = duplex(8192);
        let config = test_config("ferrosa", Some("secret"));
        let client_id = Uuid::new_v4();
        let server_id = Uuid::new_v4();

        let mut client_framed =
            Framed::new(client_io, InternodeCodec::new(config.max_frame_body_size));
        let mut server_framed =
            Framed::new(server_io, InternodeCodec::new(config.max_frame_body_size));

        let client_fut = initiate_handshake(&mut client_framed, &config, client_id);
        let server_fut = accept_handshake(&mut server_framed, &config, server_id);

        let (client_res, server_res) = tokio::join!(client_fut, server_fut);
        assert_eq!(client_res.unwrap().host_id, server_id);
        assert_eq!(server_res.unwrap().host_id, client_id);
    }

    #[tokio::test]
    async fn handshake_rejects_cluster_name_mismatch() {
        let (client_io, server_io) = duplex(8192);
        let client_config = test_config("ferrosa", None);
        let server_config = test_config("other", None);

        let mut client_framed = Framed::new(
            client_io,
            InternodeCodec::new(client_config.max_frame_body_size),
        );
        let mut server_framed = Framed::new(
            server_io,
            InternodeCodec::new(server_config.max_frame_body_size),
        );

        let client_fut = initiate_handshake(&mut client_framed, &client_config, Uuid::new_v4());
        let server_fut = accept_handshake(&mut server_framed, &server_config, Uuid::new_v4());

        let (client_res, _server_res) = tokio::join!(client_fut, server_fut);
        assert!(
            matches!(client_res, Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::HandshakeFailed(_)))
        );
    }

    #[tokio::test]
    async fn handshake_rejects_bad_psk() {
        let (client_io, server_io) = duplex(8192);
        let client_config = test_config("ferrosa", Some("secret1"));
        let server_config = test_config("ferrosa", Some("secret2"));

        let mut client_framed = Framed::new(
            client_io,
            InternodeCodec::new(client_config.max_frame_body_size),
        );
        let mut server_framed = Framed::new(
            server_io,
            InternodeCodec::new(server_config.max_frame_body_size),
        );

        let client_fut = initiate_handshake(&mut client_framed, &client_config, Uuid::new_v4());
        let server_fut = accept_handshake(&mut server_framed, &server_config, Uuid::new_v4());

        let (client_res, _server_res) = tokio::join!(client_fut, server_fut);
        assert!(
            matches!(client_res, Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::HandshakeFailed(_)))
        );
    }

    #[tokio::test]
    async fn handshake_succeeds_without_psk() {
        let (client_io, server_io) = duplex(8192);
        let config = test_config("ferrosa", None);
        let client_id = Uuid::new_v4();
        let server_id = Uuid::new_v4();

        let mut client_framed =
            Framed::new(client_io, InternodeCodec::new(config.max_frame_body_size));
        let mut server_framed =
            Framed::new(server_io, InternodeCodec::new(config.max_frame_body_size));

        let client_fut = initiate_handshake(&mut client_framed, &config, client_id);
        let server_fut = accept_handshake(&mut server_framed, &config, server_id);

        let (client_res, server_res) = tokio::join!(client_fut, server_fut);
        assert_eq!(client_res.unwrap().host_id, server_id);
        assert_eq!(server_res.unwrap().host_id, client_id);
    }

    #[tokio::test]
    async fn handshake_exchanges_cql_broadcast() {
        let (client_io, server_io) = duplex(8192);
        let mut client_config = test_config("ferrosa", None);
        client_config.cql_broadcast = Some("client-host:19042".into());
        let mut server_config = test_config("ferrosa", None);
        server_config.cql_broadcast = Some("server-host:19042".into());

        let client_id = Uuid::new_v4();
        let server_id = Uuid::new_v4();

        let mut client_framed = Framed::new(
            client_io,
            InternodeCodec::new(client_config.max_frame_body_size),
        );
        let mut server_framed = Framed::new(
            server_io,
            InternodeCodec::new(server_config.max_frame_body_size),
        );

        let client_fut = initiate_handshake(&mut client_framed, &client_config, client_id);
        let server_fut = accept_handshake(&mut server_framed, &server_config, server_id);

        let (client_res, server_res) = tokio::join!(client_fut, server_fut);
        let client_peer = client_res.unwrap();
        assert_eq!(client_peer.host_id, server_id);
        assert_eq!(client_peer.cql_broadcast, Some("server-host:19042".into()));

        let server_peer = server_res.unwrap();
        assert_eq!(server_peer.host_id, client_id);
        assert_eq!(server_peer.cql_broadcast, Some("client-host:19042".into()));
    }

    /// Both sides learn the other's capability bits: the acceptor from the
    /// Handshake, the initiator from the HandshakeAck. A node gates a new
    /// message type on the capability of the peer it SENDS to, and it is
    /// usually the initiator of that connection.
    #[tokio::test]
    async fn handshake_exchanges_capabilities_both_ways() {
        let (client_io, server_io) = duplex(8192);
        let mut client_config = test_config("ferrosa", None);
        client_config.advertised_capabilities = CAP_RESULT_CURSOR_PAGE;
        let mut server_config = test_config("ferrosa", None);
        server_config.advertised_capabilities = 0;

        let mut client_framed = Framed::new(
            client_io,
            InternodeCodec::new(client_config.max_frame_body_size),
        );
        let mut server_framed = Framed::new(
            server_io,
            InternodeCodec::new(server_config.max_frame_body_size),
        );
        let (client_res, server_res) = tokio::join!(
            initiate_handshake(&mut client_framed, &client_config, Uuid::new_v4()),
            accept_handshake(&mut server_framed, &server_config, Uuid::new_v4())
        );
        assert_eq!(client_res.unwrap().capabilities, 0);
        assert_eq!(server_res.unwrap().capabilities, CAP_RESULT_CURSOR_PAGE);
    }

    #[tokio::test]
    async fn handshake_exchanges_internode_broadcast() {
        let (client_io, server_io) = duplex(8192);
        let mut client_config = test_config("ferrosa", None);
        client_config.internode_broadcast = Some("client-node:17000".into());
        let mut server_config = test_config("ferrosa", None);
        server_config.internode_broadcast = Some("server-node:17000".into());

        let client_id = Uuid::new_v4();
        let server_id = Uuid::new_v4();

        let mut client_framed = Framed::new(
            client_io,
            InternodeCodec::new(client_config.max_frame_body_size),
        );
        let mut server_framed = Framed::new(
            server_io,
            InternodeCodec::new(server_config.max_frame_body_size),
        );

        let client_fut = initiate_handshake(&mut client_framed, &client_config, client_id);
        let server_fut = accept_handshake(&mut server_framed, &server_config, server_id);

        let (client_res, server_res) = tokio::join!(client_fut, server_fut);
        let client_peer = client_res.unwrap();
        assert_eq!(client_peer.host_id, server_id);
        assert_eq!(
            client_peer.internode_broadcast,
            Some("server-node:17000".into())
        );

        let server_peer = server_res.unwrap();
        assert_eq!(server_peer.host_id, client_id);
        assert_eq!(
            server_peer.internode_broadcast,
            Some("client-node:17000".into())
        );
    }

    #[tokio::test]
    async fn handshake_backward_compat_no_broadcast() {
        let (client_io, server_io) = duplex(8192);
        let config = test_config("ferrosa", None);
        // Neither side sets cql_broadcast — should succeed with None
        let client_id = Uuid::new_v4();
        let server_id = Uuid::new_v4();

        let mut client_framed =
            Framed::new(client_io, InternodeCodec::new(config.max_frame_body_size));
        let mut server_framed =
            Framed::new(server_io, InternodeCodec::new(config.max_frame_body_size));

        let client_fut = initiate_handshake(&mut client_framed, &config, client_id);
        let server_fut = accept_handshake(&mut server_framed, &config, server_id);

        let (client_res, server_res) = tokio::join!(client_fut, server_fut);
        let client_peer = client_res.unwrap();
        assert_eq!(client_peer.host_id, server_id);
        assert_eq!(client_peer.cql_broadcast, None);
        assert_eq!(client_peer.internode_broadcast, None);

        let server_peer = server_res.unwrap();
        assert_eq!(server_peer.host_id, client_id);
        assert_eq!(server_peer.cql_broadcast, None);
        assert_eq!(server_peer.internode_broadcast, None);
    }

    #[tokio::test]
    async fn handshake_rejects_protocol_version_mismatch() {
        let (client_io, server_io) = duplex(8192);
        let config = test_config("ferrosa", None);

        let mut client_framed =
            Framed::new(client_io, InternodeCodec::new(config.max_frame_body_size));
        let bad_handshake = Message::Handshake {
            cluster_name: "ferrosa".to_string(),
            host_id: Uuid::new_v4(),
            protocol_version: 0,
            supported_compression: vec![0],
            auth_token: vec![],
            cql_broadcast: None,
            internode_broadcast: None,
            capabilities: 0,
            data_center: None,
            rack: None,
        };
        use futures::SinkExt;
        let mut body = BytesMut::new();
        bad_handshake.encode(&mut body).unwrap();
        let frame = Frame {
            header: FrameHeader::new(
                MsgType::Handshake,
                Lane::Raft,
                0,
                u32::try_from(body.len()).unwrap(),
            ),
            body: body.freeze(),
        };
        client_framed.send(frame).await.unwrap();

        let mut server_framed =
            Framed::new(server_io, InternodeCodec::new(config.max_frame_body_size));
        let server_fut = accept_handshake(&mut server_framed, &config, Uuid::new_v4());
        assert!(matches!(
            server_fut.await,
            Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::HandshakeFailed(_))
        ));
    }

    /// The DC/rack application state rides the handshake in both directions:
    /// each side learns the DC the OTHER node advertised, not its own. Without
    /// this a peer is indistinguishable from a local-DC node.
    #[tokio::test]
    async fn handshake_exchanges_data_center_and_rack() {
        let (client_io, server_io) = duplex(8192);
        let mut client_config = test_config("ferrosa", None);
        client_config.data_center = "dc1".into();
        client_config.rack = "rack-a".into();
        let mut server_config = test_config("ferrosa", None);
        server_config.data_center = "dc2".into();
        server_config.rack = "rack-b".into();

        let client_id = Uuid::new_v4();
        let server_id = Uuid::new_v4();

        let mut client_framed = Framed::new(
            client_io,
            InternodeCodec::new(client_config.max_frame_body_size),
        );
        let mut server_framed = Framed::new(
            server_io,
            InternodeCodec::new(server_config.max_frame_body_size),
        );

        let client_fut = initiate_handshake(&mut client_framed, &client_config, client_id);
        let server_fut = accept_handshake(&mut server_framed, &server_config, server_id);

        let (client_res, server_res) = tokio::join!(client_fut, server_fut);

        // The client learns the SERVER's topology.
        let client_peer = client_res.unwrap();
        assert_eq!(client_peer.host_id, server_id);
        assert_eq!(client_peer.data_center.as_deref(), Some("dc2"));
        assert_eq!(client_peer.rack.as_deref(), Some("rack-b"));

        // The server learns the CLIENT's topology — never its own.
        let server_peer = server_res.unwrap();
        assert_eq!(server_peer.host_id, client_id);
        assert_eq!(server_peer.data_center.as_deref(), Some("dc1"));
        assert_eq!(server_peer.rack.as_deref(), Some("rack-a"));
    }

    /// A node with no configured DC must advertise nothing rather than the
    /// empty string: an empty DC name is neither "known" nor "absent" and would
    /// classify the peer into a data center that cannot exist.
    #[tokio::test]
    async fn handshake_without_configured_dc_advertises_nothing() {
        let (client_io, server_io) = duplex(8192);
        let config = test_config("ferrosa", None);
        assert!(config.data_center.is_empty() && config.rack.is_empty());

        let client_id = Uuid::new_v4();
        let server_id = Uuid::new_v4();

        let mut client_framed =
            Framed::new(client_io, InternodeCodec::new(config.max_frame_body_size));
        let mut server_framed =
            Framed::new(server_io, InternodeCodec::new(config.max_frame_body_size));

        let (client_res, server_res) = tokio::join!(
            initiate_handshake(&mut client_framed, &config, client_id),
            accept_handshake(&mut server_framed, &config, server_id)
        );

        let client_peer = client_res.unwrap();
        assert_eq!(client_peer.data_center, None);
        assert_eq!(client_peer.rack, None);
        let server_peer = server_res.unwrap();
        assert_eq!(server_peer.data_center, None);
        assert_eq!(server_peer.rack, None);
    }

    #[test]
    fn compute_auth_token_deterministic() {
        let host_id = Uuid::new_v4();
        let token1 = compute_auth_token("ferrosa", &host_id, 42, "secret");
        let token2 = compute_auth_token("ferrosa", &host_id, 42, "secret");
        assert_eq!(token1, token2);
    }

    #[test]
    fn compute_auth_token_differs_with_different_nonce() {
        let host_id = Uuid::new_v4();
        let token1 = compute_auth_token("ferrosa", &host_id, 1, "secret");
        let token2 = compute_auth_token("ferrosa", &host_id, 2, "secret");
        assert_ne!(token1, token2);
    }
}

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

//! `ColumnMetadata::char_width` on the Cap'n Proto forwarded-command frame.
//!
//! A follower forwards DDL to the Raft leader through
//! [`forward_raft_command_to_leader`]. For a leader that advertised
//! `CAP_RAFT_SCHEMA_CAPNP` the body is a `ForwardedRaftCommand` frame, and up
//! to v0.41.5 that frame had no width field: a `char(n)` column arrived at the
//! leader as `char_width: None` and the table was committed without its width.
//!
//! These tests drive the real sender against an in-process leader that runs
//! the real receive path ([`process_forwarded_command`]) and capture what it
//! would propose. The leader's advertised capabilities stand in for its build:
//!
//! - this build advertises `CAP_RAFT_SCHEMA_CHAR_WIDTH` and gets the width in
//!   the frame;
//! - v0.41.4 and v0.41.5 advertise only `CAP_RAFT_SCHEMA_CAPNP`. Their frame
//!   reader ignores the new field, so a command that carries a width is sent to
//!   them as bincode instead: v0.41.5 reads the width from it, and v0.41.4
//!   refuses it by name. A command without a width still goes as a frame.
//!
//! The v0.41.4 frames are that release's own encoder output (654dde26c,
//! `encode_forwarded_command(_, true)`) over the values in
//! `wire_compat_fixture`.

use super::*;

use std::sync::{Arc, Mutex};

use ferrosa_net::codec::MsgType;
use ferrosa_net::config::NetConfig;
use ferrosa_net::handshake::{CAP_RAFT_SCHEMA_CAPNP, LOCAL_CAPABILITIES};
use ferrosa_net::peer::PeerEventListener;
use ferrosa_net::rpc::handler::{PeerId, RpcHandler};
use ferrosa_net::rpc::server::RpcServer;
use ferrosa_net::rpc::HandlerRegistry;
use openraft::EntryPayload;
use uuid::Uuid;

use crate::config::cluster_config_wire::{deserialize_bounded, RecordLayout};
use crate::raft::wire_compat_fixture::{self as golden, json};
use crate::raft::{RaftCommand, RaftOp};
use crate::raft_forward_codec::{
    decode_forwarded_command, encode_forwarded_command, FORWARD_RAFT_FRAME_MAGIC,
};

/// v0.41.4 `encode_forwarded_command(_, true)` of the golden CreateTable.
const V0_41_4_CAPNP_CREATE_TABLE: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/forwarded_create_table_capnp_v0_41_4.bin"
));
/// v0.41.4 `encode_forwarded_command(_, true)` of the golden AlterTable.
const V0_41_4_CAPNP_ALTER_TABLE: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/forwarded_alter_table_capnp_v0_41_4.bin"
));

/// What the in-process leader saw: the raw body and the command it proposed.
#[derive(Default)]
struct Received {
    body: Option<Vec<u8>>,
    proposed: Option<RaftCommand>,
}

/// A leader whose forward handler is the production receive path.
struct CapturingLeader(Arc<Mutex<Received>>);

#[async_trait::async_trait]
impl RpcHandler for CapturingLeader {
    async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
        let Message::ClusterMembershipForward(body) = msg else {
            return None;
        };
        self.0.lock().unwrap().body = Some(body.to_vec());
        let sink = Arc::clone(&self.0);
        let ack = process_forwarded_command(&body, |cmd: RaftCommand| async move {
            sink.lock().unwrap().proposed = Some(cmd);
            Ok::<(), String>(())
        })
        .await;
        Some(Message::ClusterMembershipForwardAck(ack))
    }
}

struct NoopListener;
impl PeerEventListener for NoopListener {
    fn on_peer_connected(&self, _peer: PeerId) {}
    fn on_peer_disconnected(&self, _peer: PeerId) {}
    fn on_peer_suspected(&self, _peer: PeerId) {}
    fn on_peer_recovered(&self, _peer_id: Uuid) {}
    fn on_peer_failed(&self, _peer_id: Uuid) {}
}

/// Forward `cmd` from a follower to a leader that advertised
/// `leader_capabilities`, through the production sender, and return what the
/// leader received. The forward itself must succeed.
async fn forward_to_leader_advertising(leader_capabilities: u32, cmd: RaftCommand) -> Received {
    let received = Arc::new(Mutex::new(Received::default()));
    let registry = Arc::new(HandlerRegistry::new());
    registry.register(
        MsgType::ClusterMembershipForward,
        Arc::new(CapturingLeader(Arc::clone(&received))),
    );
    let leader_id = Uuid::new_v4();
    let config = NetConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        ..NetConfig::default()
    };
    let server = Arc::new(RpcServer::new(config, leader_id, registry));
    let addr = server.start_and_get_addr().await.unwrap();

    let follower = PeerManager::new(
        Arc::new(NetConfig::default()),
        Uuid::new_v4(),
        Arc::new(NoopListener),
    );
    follower.add_peer_entry((leader_id, addr)).await;
    follower
        .record_inbound_capabilities(leader_id, leader_capabilities)
        .await;
    assert_eq!(
        follower.peer_capabilities(leader_id).await,
        Some(leader_capabilities),
        "fixture: the follower must see the leader's advertisement before it forwards"
    );

    forward_raft_command_to_leader(&follower, leader_id, cmd)
        .await
        .expect("the leader must accept the forwarded command");
    server.shutdown(std::time::Duration::from_millis(50)).await;

    let mut guard = received.lock().unwrap();
    std::mem::take(&mut *guard)
}

fn is_capnp_frame(body: &[u8]) -> bool {
    body.len() >= 4
        && u32::from_be_bytes([body[0], body[1], body[2], body[3]]) == FORWARD_RAFT_FRAME_MAGIC
}

fn command(entries: &[openraft::Entry<crate::raft::FerrosRaftConfig>], i: usize) -> RaftCommand {
    match &entries[i].payload {
        EntryPayload::Normal(cmd) => cmd.clone(),
        other => panic!("fixture entry {i} must be a command, got {other:?}"),
    }
}

/// The golden CreateTable with `ssn` as `char(4)`.
fn create_table_with_width() -> RaftCommand {
    command(&golden::entries_with_char_width(), 0)
}

/// The golden AlterTable whose added column `v` is `char(7)`.
fn alter_table_with_width() -> RaftCommand {
    let mut cmd = command(&golden::entries(), 1);
    match &mut cmd.op {
        RaftOp::AlterTable { updates, .. } => updates.add_columns[0].char_width = Some(7),
        other => panic!("fixture entry 1 must be AlterTable, got {other:?}"),
    }
    cmd
}

fn proposed(received: &Received) -> &RaftCommand {
    received
        .proposed
        .as_ref()
        .expect("the leader must have proposed the forwarded command")
}

fn body(received: &Received) -> &[u8] {
    received
        .body
        .as_deref()
        .expect("the leader must have received a forward body")
}

/// RED before the fix: the frame had no width field, so the leader proposed
/// `ssn` with `char_width: None` (the VALUE assertion fails; the forward
/// itself succeeds).
#[tokio::test]
async fn a_char_column_forwarded_to_a_capnp_leader_keeps_its_width() {
    let cmd = create_table_with_width();
    let got = forward_to_leader_advertising(LOCAL_CAPABILITIES, cmd.clone()).await;
    assert!(
        is_capnp_frame(body(&got)),
        "a leader on this build is sent the Cap'n Proto frame"
    );
    assert_eq!(json(proposed(&got)), json(&cmd));
}

/// RED before the fix, as above, for `ALTER TABLE ... ADD v char(7)`.
#[tokio::test]
async fn an_added_char_column_forwarded_to_a_capnp_leader_keeps_its_width() {
    let cmd = alter_table_with_width();
    let got = forward_to_leader_advertising(LOCAL_CAPABILITIES, cmd.clone()).await;
    assert!(is_capnp_frame(body(&got)));
    assert_eq!(json(proposed(&got)), json(&cmd));
}

/// Mixed versions, new follower -> v0.41.4/v0.41.5 leader. RED before the fix:
/// the width went out in a frame the old leader reads as `None`.
///
/// After the fix the command goes as bincode in the layout that carries the
/// width: a v0.41.5 reader (the current layout, which this test's leader
/// decodes) keeps it, and a v0.41.4 reader (the pre-char_width layout) refuses
/// it. Neither drops it silently.
#[tokio::test]
async fn a_char_column_is_sent_as_bincode_to_a_leader_without_the_width_capability() {
    for cmd in [create_table_with_width(), alter_table_with_width()] {
        let got = forward_to_leader_advertising(CAP_RAFT_SCHEMA_CAPNP, cmd.clone()).await;
        let sent = body(&got);
        assert!(
            !is_capnp_frame(sent),
            "a width must not be sent in a frame whose reader ignores it"
        );
        assert_eq!(json(proposed(&got)), json(&cmd));
        for layout in [RecordLayout::PreCharWidth, RecordLayout::V035] {
            let read: bincode::Result<RaftCommand> = layout.read(|| deserialize_bounded(sent));
            assert!(
                read.is_err(),
                "{layout:?} must refuse a forwarded command whose columns carry char_width"
            );
        }
    }
}

/// Mixed versions: a command without a width still uses the frame with an old
/// leader, so the change does not move ordinary DDL off Cap'n Proto.
#[tokio::test]
async fn a_command_without_a_width_still_goes_capnp_to_a_leader_without_the_width_capability() {
    for cmd in [
        command(&golden::entries(), 0),
        command(&golden::entries(), 1),
    ] {
        let got = forward_to_leader_advertising(CAP_RAFT_SCHEMA_CAPNP, cmd.clone()).await;
        assert!(is_capnp_frame(body(&got)));
        assert_eq!(json(proposed(&got)), json(&cmd));
    }
}

/// Mixed versions, v0.41.4 follower -> this leader: v0.41.4's frames (no
/// width field) decode to the same values, with `char_width: None`.
#[test]
fn capnp_frames_forwarded_by_0_41_4_decode_with_no_width() {
    let entries = golden::entries();
    for (bytes, want) in [
        (V0_41_4_CAPNP_CREATE_TABLE, command(&entries, 0)),
        (V0_41_4_CAPNP_ALTER_TABLE, command(&entries, 1)),
    ] {
        assert!(is_capnp_frame(bytes), "fixture must be a v0.41.4 frame");
        let cmd = decode_forwarded_command(bytes)
            .unwrap_or_else(|e| panic!("a v0.41.4 Cap'n Proto forward no longer decodes: {e}"));
        assert_eq!(json(&cmd), json(&want));
    }
}

/// The same v0.41.4 frames through the leader's whole receive path.
#[tokio::test]
async fn capnp_frames_forwarded_by_0_41_4_are_proposed_with_their_values() {
    let entries = golden::entries();
    for (bytes, want) in [
        (V0_41_4_CAPNP_CREATE_TABLE, command(&entries, 0)),
        (V0_41_4_CAPNP_ALTER_TABLE, command(&entries, 1)),
    ] {
        let captured: Arc<Mutex<Option<RaftCommand>>> = Arc::new(Mutex::new(None));
        let sink = Arc::clone(&captured);
        let ack = process_forwarded_command(bytes, |cmd: RaftCommand| async move {
            *sink.lock().unwrap() = Some(cmd);
            Ok::<(), String>(())
        })
        .await;
        let ack: ForwardAckBody = bincode::deserialize(&ack).expect("ack is bincode");
        assert_eq!(ack, ForwardAckBody::Ok);
        let got = captured.lock().unwrap().take().expect("proposed");
        assert_eq!(json(&got), json(&want));
    }
}

/// Every width a column can carry survives the frame, including the
/// boundaries, and a column without one stays `None` beside it.
#[test]
fn the_frame_round_trips_every_width() {
    for width in [0, 1, 4, u32::MAX] {
        let mut cmd = create_table_with_width();
        if let RaftOp::CreateTable(table) = &mut cmd.op {
            table.columns.get_mut("ssn").unwrap().char_width = Some(width);
        }
        let sent = encode_forwarded_command(&cmd, true).unwrap();
        assert!(is_capnp_frame(&sent));
        assert_eq!(json(&decode_forwarded_command(&sent).unwrap()), json(&cmd));
    }
}

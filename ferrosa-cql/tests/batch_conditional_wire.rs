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

//! The BATCH opcode (0x0D) and the BATCH-level `IF`.
//!
//! A conditional batch is decided whole on one partition
//! (`router::conditional_batch`); one that spans partitions or tables is refused
//! by name and writes nothing. Both hold for the protocol opcode as for the text
//! form: `connection::handle_batch` once routed each member on its own and
//! answered void, so a driver BATCH whose one member was
//! `UPDATE ... IF revision = 0` reported success, never evaluated the condition,
//! and applied the batch's unconditional member (t_70b83093).
//!
//! These tests drive the real TCP server with raw CQL frames, because that
//! defect lived in the opcode handler: an in-process `route()` test could not
//! see it.
//!
//! Harness level: this is the level the defect lives at (the wire, the real
//! connection state machine). A unit test of `route_batch` passes today and
//! would keep passing with the handler still broken, so it cannot hold this down.

#![cfg(feature = "test-util")]

use std::time::Duration;

use bytes::{Buf, BufMut, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

use ferrosa_cql::frame::*;
use ferrosa_cql::server::{CqlServer, ServerConfig};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

/// CQL protocol batch type bytes (`[byte] <type>` in the BATCH body).
const BATCH_LOGGED: u8 = 0;
const BATCH_UNLOGGED: u8 = 1;

fn test_config() -> ServerConfig {
    ServerConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        max_connections: 10,
        auth_disabled: true,
        ..ServerConfig::default()
    }
}

async fn start_server() -> (std::net::SocketAddr, tempfile::TempDir) {
    let dir = tempfile::TempDir::new().unwrap();
    let state = ferrosa_cql::test_util::standalone_for_test(dir.path());
    let server = CqlServer::new(test_config(), state);
    let addr = server.start_background().await.unwrap();
    (addr, dir)
}

struct RawFrame {
    header: FrameHeader,
    body: Vec<u8>,
}

async fn read_frame(stream: &mut TcpStream) -> RawFrame {
    let mut hdr_buf = vec![0u8; HEADER_SIZE];
    timeout(HANDSHAKE_TIMEOUT, stream.read_exact(&mut hdr_buf))
        .await
        .expect("timed out waiting for frame header")
        .unwrap();
    let header = FrameHeader::decode(&hdr_buf).unwrap();
    let mut body = vec![0u8; header.length as usize];
    if !body.is_empty() {
        timeout(HANDSHAKE_TIMEOUT, stream.read_exact(&mut body))
            .await
            .expect("timed out waiting for frame body")
            .unwrap();
    }
    RawFrame { header, body }
}

async fn send_frame(stream: &mut TcpStream, buf: &BytesMut) {
    stream.write_all(buf).await.unwrap();
}

fn encode_startup_frame(version: u8) -> BytesMut {
    let mut body = BytesMut::new();
    body.put_u16(1);
    let key = b"CQL_VERSION";
    body.put_u16(key.len() as u16);
    body.put_slice(key);
    let val = b"3.0.0";
    body.put_u16(val.len() as u16);
    body.put_slice(val);

    let header = FrameHeader {
        version,
        flags: 0,
        stream_id: 0,
        opcode: Opcode::Startup,
        length: body.len() as u32,
    };
    let mut buf = BytesMut::new();
    header.encode(&mut buf);
    buf.extend_from_slice(&body);
    buf
}

fn encode_query_frame(version: u8, stream_id: i16, query: &str) -> BytesMut {
    let query_bytes = query.as_bytes();
    let mut body = BytesMut::new();
    body.put_i32(query_bytes.len() as i32);
    body.put_slice(query_bytes);
    body.put_u16(0x0001); // consistency ONE
    body.put_u8(0); // flags: none

    let header = FrameHeader {
        version,
        flags: 0,
        stream_id,
        opcode: Opcode::Query,
        length: body.len() as u32,
    };
    let mut buf = BytesMut::new();
    header.encode(&mut buf);
    buf.extend_from_slice(&body);
    buf
}

/// One BATCH member carrying an inline query string and no bound values.
fn batch_member(query: &str) -> BytesMut {
    let mut m = BytesMut::new();
    m.put_u8(0); // <kind> 0 = query string
    let q = query.as_bytes();
    m.put_i32(q.len() as i32);
    m.put_slice(q);
    m.put_u16(0); // zero bound values
    m
}

/// The BATCH opcode body: `[byte type][short n](<member>)*[short consistency]`.
fn encode_batch_frame(version: u8, stream_id: i16, batch_type: u8, members: &[&str]) -> BytesMut {
    let mut body = BytesMut::new();
    body.put_u8(batch_type);
    body.put_u16(members.len() as u16);
    for q in members {
        body.extend_from_slice(&batch_member(q));
    }
    body.put_u16(0x0001); // consistency ONE

    let header = FrameHeader {
        version,
        flags: 0,
        stream_id,
        opcode: Opcode::Batch,
        length: body.len() as u32,
    };
    let mut buf = BytesMut::new();
    header.encode(&mut buf);
    buf.extend_from_slice(&body);
    buf
}

async fn handshake(version: u8) -> TcpStream {
    let (addr, _dir) = start_server().await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    send_frame(&mut stream, &encode_startup_frame(version)).await;
    let ready = read_frame(&mut stream).await;
    assert_eq!(
        ready.header.opcode,
        Opcode::Ready,
        "STARTUP must yield READY"
    );
    stream
}

/// Send one statement and return the reply frame. Keeps `_dir` alive at the
/// caller by taking the stream; the TempDir is leaked into the stream's test
/// body deliberately, see [`handshake_with_dir`].
async fn query(stream: &mut TcpStream, version: u8, id: i16, cql: &str) -> RawFrame {
    send_frame(stream, &encode_query_frame(version, id, cql)).await;
    read_frame(stream).await
}

/// Decode an ERROR body into `(code, message)`.
fn decode_error(body: &[u8]) -> (u32, String) {
    let mut cur = body;
    let code = cur.get_u32();
    let len = cur.get_u16() as usize;
    let msg = String::from_utf8_lossy(&cur[..len]).to_string();
    (code, msg)
}

/// A Rows RESULT body's row count (after v3/v4 metadata). Every Ferrosa Rows
/// reply carries `Global_tables_spec`, so the metadata is one keyspace string,
/// one table string, then one entry per column.
fn rows_count(body: &[u8]) -> usize {
    let mut cur = body;
    assert_eq!(cur.get_i32(), 0x0002, "expected a Rows result kind");
    let _flags = cur.get_i32();
    let n_cols = cur.get_i32() as usize;
    // keyspace
    let ks_len = cur.get_u16() as usize;
    cur.advance(ks_len);
    // table
    let t_len = cur.get_u16() as usize;
    cur.advance(t_len);
    for _ in 0..n_cols {
        let name_len = cur.get_u16() as usize;
        cur.advance(name_len);
        let _type = cur.get_u16();
    }
    cur.get_i32() as usize
}

/// `bc.auth.revision` for key 1, or `None` when the row is absent.
///
/// The column is `bigint`, so the single cell decodes as 8 bytes; the helper
/// states that rather than carrying a width knob nothing varies.
async fn read_revision(stream: &mut TcpStream, version: u8, id: i16) -> Option<i64> {
    let reply = query(
        stream,
        version,
        id,
        "SELECT revision FROM bc.auth WHERE k = 1",
    )
    .await;
    if reply.header.opcode == Opcode::Error {
        let (code, msg) = decode_error(&reply.body);
        panic!("SELECT failed: {code:#06x} {msg}");
    }
    assert_eq!(reply.header.opcode, Opcode::Result);
    if rows_count(&reply.body) == 0 {
        return None;
    }
    // v3/v4 row: [kind][flags][n_cols][ks][table][name][type][rows][len][8 bytes]
    let mut cur = reply.body.as_slice();
    cur.advance(4); // kind
    let _flags = cur.get_i32();
    assert_eq!(cur.get_i32(), 1, "one column");
    let ks_len = cur.get_u16() as usize;
    cur.advance(ks_len);
    let t_len = cur.get_u16() as usize;
    cur.advance(t_len);
    let name_len = cur.get_u16() as usize;
    cur.advance(name_len);
    let _ty = cur.get_u16();
    let _rows = cur.get_i32();
    let _len = cur.get_i32();
    Some(cur.get_i64())
}

async fn user_rows(stream: &mut TcpStream, version: u8, k: i32) -> usize {
    let reply = query(
        stream,
        version,
        30 + i16::try_from(k).expect("test keys fit i16"),
        &format!("SELECT owner FROM bc.users WHERE k = {k}"),
    )
    .await;
    assert_eq!(
        reply.header.opcode,
        Opcode::Result,
        "SELECT failed: {:?}",
        decode_error(&reply.body)
    );
    rows_count(&reply.body)
}

async fn seed(stream: &mut TcpStream, version: u8) {
    for (id, cql) in [
        (1, "CREATE KEYSPACE bc WITH REPLICATION = {'class':'SimpleStrategy','replication_factor':1}"),
        (2, "CREATE TABLE bc.auth (k int PRIMARY KEY, revision bigint)"),
        (3, "CREATE TABLE bc.users (k int PRIMARY KEY, owner text)"),
        (4, "INSERT INTO bc.auth (k, revision) VALUES (1, 0)"),
    ] {
        let reply = query(stream, version, id, cql).await;
        assert_eq!(
            reply.header.opcode,
            Opcode::Result,
            "seed statement `{cql}` failed: {:?}",
            decode_error(&reply.body)
        );
    }
}

/// A driver BATCH with one conditional member whose condition is TRUE and one
/// unconditional member of ANOTHER table cannot be decided in one step, so it is
/// refused by name and writes neither member.
#[tokio::test]
async fn a_conditional_batch_opcode_over_two_tables_is_refused_by_name() {
    const V: u8 = 0x04;
    let mut s = handshake(V).await;
    seed(&mut s, V).await;

    let frame = encode_batch_frame(
        V,
        10,
        BATCH_LOGGED,
        &[
            "UPDATE bc.auth SET revision = 1 WHERE k = 1 IF revision = 0",
            "INSERT INTO bc.users (k, owner) VALUES (1, 'alice')",
        ],
    );
    send_frame(&mut s, &frame).await;
    let reply = read_frame(&mut s).await;

    // The verdict must be loud and must name the BATCH conditional scope.
    assert_eq!(
        reply.header.opcode,
        Opcode::Error,
        "a conditional BATCH member must be refused, not acked; got {:?} with body {:?}",
        reply.header.opcode,
        String::from_utf8_lossy(&reply.body)
    );
    let (code, msg) = decode_error(&reply.body);
    assert_eq!(code, 0x2200, "expected Invalid");
    assert!(
        msg.contains("conditional BATCH must write the same table"),
        "the refusal must name the BATCH conditional scope, got: {msg}"
    );

    // And nothing may have been written — the unconditional member included.
    assert_eq!(
        read_revision(&mut s, V, 20).await,
        Some(0),
        "the conditional member must not apply, and the batch must not have written revision"
    );
    assert_eq!(
        user_rows(&mut s, V, 1).await,
        0,
        "a refused batch must apply NONE of its members"
    );
}

/// A conditional batch on one partition is decided, whatever its batch type: the
/// reply says whether it applied, and a failed condition writes no member.
#[tokio::test]
async fn a_conditional_batch_opcode_on_one_partition_is_decided() {
    const V: u8 = 0x04;
    let mut s = handshake(V).await;
    seed(&mut s, V).await;

    for batch_type in [BATCH_LOGGED, BATCH_UNLOGGED] {
        for (expected, revision) in [(true, 1), (false, 1)] {
            if expected {
                let reset = "UPDATE bc.auth SET revision = 0 WHERE k = 1";
                assert_eq!(
                    query(&mut s, V, 9, reset).await.header.opcode,
                    Opcode::Result
                );
            }
            let frame = encode_batch_frame(
                V,
                10,
                batch_type,
                &["UPDATE bc.auth SET revision = 1 WHERE k = 1 IF revision = 0"],
            );
            send_frame(&mut s, &frame).await;
            let reply = read_frame(&mut s).await;
            assert_eq!(reply.header.opcode, Opcode::Result);
            assert_eq!(first_cell_is_true(&reply.body), expected);
            assert_eq!(read_revision(&mut s, V, 20).await, Some(revision));
        }
    }
}

/// Whether the first cell of the first row, `[applied]`, is true.
fn first_cell_is_true(body: &[u8]) -> bool {
    let mut cur = body;
    cur.advance(8); // kind, flags
    let columns = cur.get_i32();
    for _ in 0..2 {
        let n = cur.get_u16() as usize;
        cur.advance(n);
    }
    for _ in 0..columns {
        let n = cur.get_u16() as usize;
        cur.advance(n + 2);
    }
    assert_eq!(cur.get_i32(), 1, "one row");
    assert_eq!(cur.get_i32(), 1, "a boolean cell");
    cur[0] == 1
}

/// **An unconditional BATCH has nothing for Accord to decide** (in-process,
/// cluster mode).
///
/// `route_decision` sends a BATCH to Accord when serial consistency is set.
/// `route_lwt_via_accord` materializes ONE
/// mutation — so falling through would apply a batch's first member and report
/// success. The refusal must name the batch: in this fixture the Accord wiring is
/// absent, which is exactly the shape whose old verdict was "LWT routing to Accord
/// is not yet implemented" — a message that sends the client after an unrelated
/// feature.
///
/// This one is in-process rather than on the wire because cluster mode plus the
/// Accord wiring is not a server fixture; the wire tests above cover every reply a
/// driver can observe in the shipped single-node shape, and this covers the branch
/// the cluster shape takes.
#[tokio::test]
async fn a_batch_at_serial_consistency_is_refused_by_name() {
    let dir = tempfile::TempDir::new().unwrap();
    let state = ferrosa_cql::test_util::standalone_for_test(dir.path());
    // Switch the holder to Cluster: `route_decision` then answers Accord for a
    // BATCH at serial consistency, which is the branch under test.
    let ring = std::sync::Arc::new(arc_swap::ArcSwap::from_pointee(
        ferrosa_cluster::ring::TokenRing::new(),
    ));
    let raft_state = ferrosa_cluster::RaftClusterState::new(ring, 1);
    state.cluster_state.store(std::sync::Arc::new(
        ferrosa_cluster::ClusterStateHolder::Cluster(raft_state),
    ));

    let auth = ferrosa_schema::auth::role::AuthContext {
        role: "cassandra".into(),
        is_superuser: true,
        must_change_password: false,
    };
    let no_ks = None;
    let ctx = ferrosa_cql::router::RequestContext {
        auth: &auth,
        current_keyspace: &no_ks,
        consistency: ferrosa_cluster::consistency::ConsistencyLevel::Serial,
        // What `build_request_context` derives for a regular SERIAL consistency
        // (`effective_serial_consistency`): the signal `route_decision` keys on.
        serial_consistency: Some(ferrosa_cluster::consistency::ConsistencyLevel::Serial),
        paging: ferrosa_cql::paging::PagingParams::default(),
        client_address: String::new(),
        protocol_version: 4,
    };

    let stmt = ferrosa_cql::parser::parse(
        "BEGIN BATCH INSERT INTO bc.users (k, owner) VALUES (3, 'lin') APPLY BATCH",
    )
    .unwrap();
    let err = match ferrosa_cql::router::route(&state, &ctx, stmt).await {
        Ok(_) => panic!("a BATCH at serial consistency must be refused, not routed"),
        Err(e) => e,
    };
    let text = format!("{err}");
    assert!(
        text.contains("an unconditional BATCH statement at SERIAL consistency"),
        "the refusal must name the batch, not the Accord wiring; got: {text}"
    );
    assert!(
        !text.contains("LWT routing to Accord is not yet implemented"),
        "the client must not be sent after an unrelated missing feature; got: {text}"
    );
    assert!(
        !text.contains("  "),
        "the refusal must not carry source indentation; got: {text:?}"
    );
    assert!(
        text.contains("SERIAL consistency (issue it at a non-serial consistency level)"),
        "the refusal must read as one sentence; got: {text:?}"
    );
}

/// **Atomicity.** A LOGGED batch is one atomic unit. When its later member is
/// rejected by the router (here: an unknown column), the earlier member must not
/// be visible: today each member is routed independently and the first one's row
/// stays written, and the reply does report the error, so a client sees a failed
/// batch that half-applied.
#[tokio::test]
async fn a_batch_opcode_whose_later_member_fails_applies_nothing() {
    const V: u8 = 0x04;
    let mut s = handshake(V).await;
    seed(&mut s, V).await;

    let frame = encode_batch_frame(
        V,
        10,
        BATCH_LOGGED,
        &[
            "INSERT INTO bc.users (k, owner) VALUES (7, 'grace')",
            "INSERT INTO bc.users (k, nosuchcolumn) VALUES (8, 'x')",
        ],
    );
    send_frame(&mut s, &frame).await;
    let reply = read_frame(&mut s).await;
    assert_eq!(
        reply.header.opcode,
        Opcode::Error,
        "a batch whose member is invalid must fail"
    );

    assert_eq!(
        user_rows(&mut s, V, 7).await,
        0,
        "a failed LOGGED batch must not leave its first member applied"
    );
}

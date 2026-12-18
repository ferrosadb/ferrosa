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

//! CREATE TABLE and ALTER TABLE ADD refuse a column type that names neither a
//! built-in type nor an existing user type (t_e3ba3c8b).
//!
//! Cassandra 5.0 refuses `CREATE TABLE cov.bad_type (k int PRIMARY KEY, x
//! notatype)` with "Unknown type cov.notatype". ferrosa created the table,
//! storing the type name as an opaque string, and listed it in
//! system_schema.tables.
//!
//! Harness level: the real TCP server, raw CQL v4 frames, a standalone node.

#![cfg(feature = "test-util")]

use std::time::Duration;

use bytes::{Buf, BufMut, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

use ferrosa_cql::frame::*;
use ferrosa_cql::server::{CqlServer, ServerConfig};

const IO_TIMEOUT: Duration = Duration::from_secs(10);
const V4: u8 = 0x04;
const INVALID: u32 = 0x2200;

struct Reply {
    opcode: Opcode,
    body: Vec<u8>,
}

impl Reply {
    /// `(code, message)` of an ERROR reply; panics on anything else.
    fn error(&self, what: &str) -> (u32, String) {
        assert_eq!(self.opcode, Opcode::Error, "{what} must be refused");
        let mut cur = &self.body[..];
        let code = cur.get_u32();
        let len = cur.get_u16() as usize;
        (code, String::from_utf8_lossy(&cur[..len]).into_owned())
    }

    fn must_succeed(self, what: &str) -> Self {
        if self.opcode == Opcode::Error {
            let (code, msg) = self.error(what);
            panic!("{what} failed: [{code:#06x}] {msg}");
        }
        self
    }
}

fn assert_refused(reply: &Reply, what: &str, message: &str) {
    let (code, msg) = reply.error(what);
    assert_eq!(code, INVALID, "{what}: {msg}");
    assert!(
        msg.contains(message),
        "{what}: got {msg:?}, want {message:?}"
    );
}

struct Conn {
    stream: TcpStream,
    next_id: i16,
}

impl Conn {
    async fn open() -> (Self, tempfile::TempDir) {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let state = ferrosa_cql::test_util::standalone_for_test(dir.path());
        let config = ServerConfig {
            bind_addr: "127.0.0.1:0".parse().expect("bind addr"),
            max_connections: 10,
            auth_disabled: true,
            ..ServerConfig::default()
        };
        let addr = CqlServer::new(config, state)
            .start_background()
            .await
            .expect("server starts");
        let stream = TcpStream::connect(addr).await.expect("connect");
        let mut conn = Self { stream, next_id: 0 };
        let mut body = BytesMut::new();
        body.put_u16(1);
        for s in ["CQL_VERSION", "3.0.0"] {
            body.put_u16(s.len() as u16);
            body.put_slice(s.as_bytes());
        }
        let ready = conn.round_trip(Opcode::Startup, &body).await;
        assert_eq!(ready.opcode, Opcode::Ready, "STARTUP must yield READY");
        (conn, dir)
    }

    async fn round_trip(&mut self, opcode: Opcode, body: &[u8]) -> Reply {
        self.next_id += 1;
        let header = FrameHeader {
            version: V4,
            flags: 0,
            stream_id: self.next_id,
            opcode,
            length: body.len() as u32,
        };
        let mut buf = BytesMut::new();
        header.encode(&mut buf);
        buf.extend_from_slice(body);
        self.stream.write_all(&buf).await.expect("write frame");
        let mut hdr = vec![0u8; HEADER_SIZE];
        timeout(IO_TIMEOUT, self.stream.read_exact(&mut hdr))
            .await
            .expect("timed out waiting for a reply header")
            .expect("read header");
        let header = FrameHeader::decode(&hdr).expect("decode header");
        let mut body = vec![0u8; header.length as usize];
        if !body.is_empty() {
            timeout(IO_TIMEOUT, self.stream.read_exact(&mut body))
                .await
                .expect("timed out waiting for a reply body")
                .expect("read body");
        }
        Reply {
            opcode: header.opcode,
            body,
        }
    }

    async fn query(&mut self, cql: &str) -> Reply {
        let mut body = BytesMut::new();
        body.put_i32(cql.len() as i32);
        body.put_slice(cql.as_bytes());
        body.put_u16(0x0001);
        body.put_u8(0);
        self.round_trip(Opcode::Query, &body).await
    }

    async fn ok(&mut self, cql: &str) -> Reply {
        self.query(cql).await.must_succeed(cql)
    }
}

async fn keyspace() -> (Conn, tempfile::TempDir) {
    let (mut conn, dir) = Conn::open().await;
    conn.ok("CREATE KEYSPACE cov WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
        .await;
    (conn, dir)
}

#[tokio::test]
async fn create_table_with_an_unknown_column_type_is_refused() {
    let (mut conn, _dir) = keyspace().await;
    let reply = conn
        .query("CREATE TABLE cov.bad_type (k int PRIMARY KEY, x notatype)")
        .await;
    assert_refused(&reply, "unknown column type", "Unknown type cov.notatype");
    // Nothing was created: the same name is free for a valid table.
    conn.ok("CREATE TABLE cov.bad_type (k int PRIMARY KEY, x int)")
        .await;
}

#[tokio::test]
async fn an_unknown_type_nested_in_a_collection_is_refused() {
    let (mut conn, _dir) = keyspace().await;
    for (cql, what) in [
        (
            "CREATE TABLE cov.t1 (k int PRIMARY KEY, x list<notatype>)",
            "list",
        ),
        (
            "CREATE TABLE cov.t2 (k int PRIMARY KEY, x frozen<map<text, nope>>)",
            "frozen map",
        ),
        (
            "CREATE TABLE cov.t3 (k int PRIMARY KEY, x tuple<int, nope>)",
            "tuple",
        ),
        (
            "CREATE TABLE cov.t4 (k notatype PRIMARY KEY, x int)",
            "key column",
        ),
    ] {
        let reply = conn.query(cql).await;
        let (code, msg) = reply.error(what);
        assert_eq!(code, INVALID, "{what}: {msg}");
        assert!(msg.starts_with("Unknown type "), "{what}: got {msg:?}");
    }
}

#[tokio::test]
async fn alter_table_add_with_an_unknown_type_is_refused() {
    let (mut conn, _dir) = keyspace().await;
    conn.ok("CREATE TABLE cov.t (k int PRIMARY KEY)").await;
    let reply = conn.query("ALTER TABLE cov.t ADD x notatype").await;
    assert_refused(
        &reply,
        "ALTER ADD unknown type",
        "Unknown type cov.notatype",
    );
    // Nothing was added: the same column name is free for a valid type.
    conn.ok("ALTER TABLE cov.t ADD x int").await;
}

/// Control: built-in, collection, vector and user types all still resolve.
#[tokio::test]
async fn known_types_still_create() {
    let (mut conn, _dir) = keyspace().await;
    conn.ok("CREATE TYPE cov.addr (street text, zip int)").await;
    conn.ok(
        "CREATE TABLE cov.ok (k int PRIMARY KEY, a text, b bigint, c uuid, d timestamp, \
         e list<int>, f set<text>, g map<text, frozen<addr>>, h frozen<addr>, \
         i tuple<int, text>, j vector<float, 3>, l decimal, m varint, n duration, o inet)",
    )
    .await;
    conn.ok("ALTER TABLE cov.ok ADD p addr").await;
}

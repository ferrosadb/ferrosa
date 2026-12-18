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

//! system_schema.columns reports a tuple column as `frozen<tuple<...>>`, as
//! Cassandra 5.0 does (t_9bc4db01).
//!
//! ferrosa reported `tuple<int, text>`. Drivers build their type metadata from
//! this table.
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
const KIND_ROWS: i32 = 0x0002;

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

/// `(column_name, type)` rows of a two-text-column ROWS reply, sorted.
fn text_pairs(reply: &Reply) -> Vec<(String, String)> {
    let mut cur = &reply.body[..];
    assert_eq!(cur.get_i32(), KIND_ROWS, "ROWS");
    let flags = cur.get_i32();
    let cols = cur.get_i32();
    assert_eq!(cols, 2, "two columns");
    assert_eq!(flags & 0x0002, 0, "one page");
    let skip = |cur: &mut &[u8]| {
        let n = cur.get_u16() as usize;
        cur.advance(n);
    };
    let global = flags & 0x0001 != 0;
    if global {
        skip(&mut cur);
        skip(&mut cur);
    }
    for _ in 0..cols {
        if !global {
            skip(&mut cur);
            skip(&mut cur);
        }
        skip(&mut cur);
        cur.advance(2);
    }
    let rows = cur.get_i32();
    let text = |cur: &mut &[u8]| {
        let n = cur.get_i32() as usize;
        let s = String::from_utf8(cur[..n].to_vec()).expect("utf8");
        cur.advance(n);
        s
    };
    let mut out: Vec<(String, String)> = (0..rows)
        .map(|_| (text(&mut cur), text(&mut cur)))
        .collect();
    out.sort();
    out
}

#[tokio::test]
async fn system_schema_columns_reports_tuples_frozen() {
    let (mut conn, _dir) = Conn::open().await;
    conn.ok(
        "CREATE KEYSPACE r WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
    )
    .await;
    conn.ok(
        "CREATE TABLE r.t (k int PRIMARY KEY, tup tuple<int, text>, \
         lt list<frozen<tuple<int, text>>>, ft frozen<tuple<int, int>>)",
    )
    .await;
    let reply = conn
        .ok("SELECT column_name, type FROM system_schema.columns \
             WHERE keyspace_name = 'r' AND table_name = 't'")
        .await;
    let types = text_pairs(&reply);
    let want = [
        ("ft", "frozen<tuple<int, int>>"),
        ("k", "int"),
        ("lt", "list<frozen<tuple<int, text>>>"),
        ("tup", "frozen<tuple<int, text>>"),
    ];
    let want: Vec<(String, String)> = want
        .iter()
        .map(|(c, t)| (c.to_string(), t.to_string()))
        .collect();
    assert_eq!(types, want);
}

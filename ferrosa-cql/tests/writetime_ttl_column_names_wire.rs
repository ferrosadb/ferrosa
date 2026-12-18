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

//! A `writetime(c)` / `ttl(c)` result column is named by its call text,
//! `writetime(c)` / `ttl(c)`, as Cassandra 5.0 names it (t_fd1c60ec).
//!
//! ferrosa named both columns by the bare function name, `writetime` and
//! `ttl`, so a driver reading the row by name found nothing.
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
const KIND_PREPARED: i32 = 0x0004;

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

    async fn prepare(&mut self, cql: &str) -> Reply {
        let mut body = BytesMut::new();
        body.put_i32(cql.len() as i32);
        body.put_slice(cql.as_bytes());
        self.round_trip(Opcode::Prepare, &body)
            .await
            .must_succeed(cql)
    }

    async fn ok(&mut self, cql: &str) -> Reply {
        self.query(cql).await.must_succeed(cql)
    }
}

/// Skip one `[option]` type spec; only scalar types appear in these tests.
fn skip_scalar_type(cur: &mut &[u8]) {
    let id = cur.get_u16();
    assert!(id < 0x0020, "scalar column type expected, got {id:#06x}");
}

/// The column names of a `<metadata>` block (rows or prepared-result).
fn metadata_names(cur: &mut &[u8]) -> Vec<String> {
    let flags = cur.get_i32();
    let cols = cur.get_i32() as usize;
    if flags & 0x0002 != 0 {
        let n = cur.get_i32() as usize;
        cur.advance(n);
    }
    let global = flags & 0x0001 != 0;
    let skip = |cur: &mut &[u8]| {
        let n = cur.get_u16() as usize;
        cur.advance(n);
    };
    if global {
        skip(cur);
        skip(cur);
    }
    (0..cols)
        .map(|_| {
            if !global {
                skip(cur);
                skip(cur);
            }
            let n = cur.get_u16() as usize;
            let name = String::from_utf8(cur[..n].to_vec()).expect("utf8");
            cur.advance(n);
            skip_scalar_type(cur);
            name
        })
        .collect()
}

fn rows_names(reply: &Reply) -> Vec<String> {
    let mut cur = &reply.body[..];
    assert_eq!(cur.get_i32(), KIND_ROWS, "ROWS");
    metadata_names(&mut cur)
}

/// The result-metadata column names of a PREPARED reply.
fn prepared_result_names(reply: &Reply) -> Vec<String> {
    let mut cur = &reply.body[..];
    assert_eq!(cur.get_i32(), KIND_PREPARED, "PREPARED");
    let id_len = cur.get_u16() as usize;
    cur.advance(id_len);
    // Bound-variable metadata: flags, count, pk-index count and indices, specs.
    let flags = cur.get_i32();
    let vars = cur.get_i32() as usize;
    let pk = cur.get_i32() as usize;
    cur.advance(2 * pk);
    assert_eq!(flags & 0x0001, 0x0001, "bound variables use a global spec");
    for _ in 0..2 {
        let n = cur.get_u16() as usize;
        cur.advance(n);
    }
    for _ in 0..vars {
        let n = cur.get_u16() as usize;
        cur.advance(n);
        skip_scalar_type(&mut cur);
    }
    metadata_names(&mut cur)
}

async fn seeded() -> (Conn, tempfile::TempDir) {
    let (mut conn, dir) = Conn::open().await;
    conn.ok("CREATE KEYSPACE cov WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
        .await;
    conn.ok("CREATE TABLE cov.nu (k int PRIMARY KEY, a text, t text)")
        .await;
    conn.ok("INSERT INTO cov.nu (k, a, t) VALUES (30, 'batch-ts', 'x') USING TIMESTAMP 5000")
        .await;
    (conn, dir)
}

/// The bench's queries, as QUERY: the columns carry the call text.
#[tokio::test]
async fn writetime_and_ttl_columns_are_named_by_their_call() {
    let (mut conn, _dir) = seeded().await;
    let reply = conn
        .ok("SELECT k, a, WRITETIME(a) FROM cov.nu WHERE k IN (30, 31)")
        .await;
    assert_eq!(rows_names(&reply), ["k", "a", "writetime(a)"]);
    let reply = conn.ok("SELECT TTL(t) FROM cov.nu WHERE k = 30").await;
    assert_eq!(rows_names(&reply), ["ttl(t)"]);
}

/// PREPARE result metadata must name the column as EXECUTE will.
#[tokio::test]
async fn prepared_writetime_and_ttl_columns_are_named_by_their_call() {
    let (mut conn, _dir) = seeded().await;
    let reply = conn
        .prepare("SELECT a, writetime(a), ttl(t) FROM cov.nu WHERE k = ?")
        .await;
    assert_eq!(
        prepared_result_names(&reply),
        ["a", "writetime(a)", "ttl(t)"]
    );
}

/// Control: an alias still wins over the call text.
#[tokio::test]
async fn an_alias_still_names_the_column() {
    let (mut conn, _dir) = seeded().await;
    let reply = conn
        .ok("SELECT writetime(a) AS w, ttl(t) AS l FROM cov.nu WHERE k = 30")
        .await;
    assert_eq!(rows_names(&reply), ["w", "l"]);
}

#[tokio::test]
async fn oracle_writetime_returns_the_winning_cell_timestamp_for_each_partition() {
    let (mut conn, _dir) = seeded().await;
    conn.ok("INSERT INTO cov.nu (k, a) VALUES (31, 'other') USING TIMESTAMP 7000")
        .await;
    conn.ok("UPDATE cov.nu USING TIMESTAMP 100 SET a = 'older' WHERE k=30")
        .await;
    for (predicate, expected) in [
        ("k=30", vec![(30, 5000_i64)]),
        ("k IN (30,31)", vec![(30, 5000), (31, 7000)]),
    ] {
        let reply = conn
            .ok(&format!(
                "SELECT k, writetime(a) AS w FROM cov.nu WHERE {predicate}"
            ))
            .await;
        let mut cur = &reply.body[..];
        assert_eq!(cur.get_i32(), KIND_ROWS);
        assert_eq!(metadata_names(&mut cur), ["k", "w"]);
        let mut actual = Vec::new();
        for _ in 0..cur.get_i32() {
            assert_eq!(cur.get_i32(), 4);
            let key = cur.get_i32();
            assert_eq!(cur.get_i32(), 8);
            actual.push((key, cur.get_i64()));
        }
        actual.sort_unstable();
        assert_eq!(actual, expected);
    }
}

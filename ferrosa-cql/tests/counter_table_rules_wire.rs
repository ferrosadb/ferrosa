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

//! Counter tables refuse INSERT and refuse mixing in non-counter columns
//! (t_09812803).
//!
//! Cassandra 5.0 refuses `INSERT INTO <counter table>` ("INSERT statements
//! are not allowed on counter tables, use UPDATE instead") and a CREATE TABLE
//! whose non-key columns mix counter and non-counter types ("Cannot mix
//! counter and non counter columns in the same table"). ferrosa accepted both,
//! and the accepted INSERT then read back as an extra counter row.
//!
//! Harness level: the real TCP server, raw CQL v4 frames, a standalone node.
//! Each INSERT path is driven separately (QUERY, prepared EXECUTE with its
//! fast path, BATCH), and every refusal is checked against what reads back.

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
const INVALID: u32 = 0x2200;
const INSERT_REFUSED: &str =
    "INSERT statements are not allowed on counter tables, use UPDATE instead";
const MIX_REFUSED: &str = "Cannot mix counter and non counter columns in the same table";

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

    async fn prepare(&mut self, cql: &str) -> Reply {
        let mut body = BytesMut::new();
        body.put_i32(cql.len() as i32);
        body.put_slice(cql.as_bytes());
        self.round_trip(Opcode::Prepare, &body).await
    }

    async fn execute(&mut self, id: &[u8], values: &[&[u8]]) -> Reply {
        let mut body = BytesMut::new();
        body.put_u16(id.len() as u16);
        body.put_slice(id);
        body.put_u16(0x0001);
        body.put_u8(0x01);
        body.put_u16(values.len() as u16);
        for v in values {
            body.put_i32(v.len() as i32);
            body.put_slice(v);
        }
        self.round_trip(Opcode::Execute, &body).await
    }

    /// An UNLOGGED BATCH of query strings.
    async fn batch(&mut self, statements: &[&str]) -> Reply {
        let mut body = BytesMut::new();
        body.put_u8(1);
        body.put_u16(statements.len() as u16);
        for s in statements {
            body.put_u8(0);
            body.put_i32(s.len() as i32);
            body.put_slice(s.as_bytes());
            body.put_u16(0);
        }
        body.put_u16(0x0001);
        body.put_u8(0);
        self.round_trip(Opcode::Batch, &body).await
    }

    /// The text partition keys of `SELECT k FROM cov.counters`, sorted.
    async fn counter_keys(&mut self) -> Vec<String> {
        let reply = self.ok("SELECT k FROM cov.counters").await;
        let mut cur = &reply.body[..];
        assert_eq!(cur.get_i32(), KIND_ROWS, "ROWS");
        let flags = cur.get_i32();
        let cols = cur.get_i32();
        assert_eq!(cols, 1, "one column");
        if flags & 0x0002 != 0 {
            let n = cur.get_i32() as usize;
            cur.advance(n);
        }
        if flags & 0x0004 == 0 {
            // One column: keyspace, table and column name either way (global
            // spec or per-column spec), then the 2-byte type id.
            for _ in 0..3 {
                let n = cur.get_u16() as usize;
                cur.advance(n);
            }
            cur.advance(2);
        }
        let rows = cur.get_i32();
        let mut keys: Vec<String> = (0..rows)
            .map(|_| {
                let len = cur.get_i32() as usize;
                let k = String::from_utf8(cur[..len].to_vec()).expect("utf8");
                cur.advance(len);
                k
            })
            .collect();
        keys.sort();
        keys
    }
}

/// A counter table holding one counted row, `a`.
async fn counters() -> (Conn, tempfile::TempDir) {
    let (mut conn, dir) = Conn::open().await;
    conn.ok("CREATE KEYSPACE cov WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
        .await;
    conn.ok("CREATE TABLE cov.counters (k text PRIMARY KEY, c counter, d counter)")
        .await;
    conn.ok("UPDATE cov.counters SET c = c + 1 WHERE k = 'a'")
        .await;
    (conn, dir)
}

#[tokio::test]
async fn insert_into_a_counter_table_is_refused_and_writes_nothing() {
    let (mut conn, _dir) = counters().await;
    let reply = conn
        .query("INSERT INTO cov.counters (k, c) VALUES ('b', 1)")
        .await;
    assert_refused(&reply, "INSERT into a counter table", INSERT_REFUSED);
    assert_eq!(
        conn.counter_keys().await,
        ["a"],
        "the refused INSERT wrote nothing"
    );
}

/// The prepared path has its own INSERT fast path; it must refuse too (at
/// PREPARE, as Cassandra does, or at EXECUTE) and write nothing.
#[tokio::test]
async fn a_prepared_insert_into_a_counter_table_is_refused() {
    let (mut conn, _dir) = counters().await;
    let prepared = conn
        .prepare("INSERT INTO cov.counters (k, c) VALUES (?, ?)")
        .await;
    let reply = if prepared.opcode == Opcode::Error {
        prepared
    } else {
        let mut cur = &prepared.body[..];
        assert_eq!(cur.get_i32(), KIND_PREPARED, "PREPARED result");
        let n = cur.get_u16() as usize;
        let id = cur[..n].to_vec();
        conn.execute(&id, &[b"b", &1i64.to_be_bytes()]).await
    };
    assert_refused(
        &reply,
        "prepared INSERT into a counter table",
        INSERT_REFUSED,
    );
    assert_eq!(
        conn.counter_keys().await,
        ["a"],
        "the refused INSERT wrote nothing"
    );
}

#[tokio::test]
async fn a_batched_insert_into_a_counter_table_is_refused() {
    let (mut conn, _dir) = counters().await;
    let reply = conn
        .batch(&["INSERT INTO cov.counters (k, c) VALUES ('b', 1)"])
        .await;
    assert_refused(&reply, "BATCH INSERT into a counter table", INSERT_REFUSED);
    assert_eq!(
        conn.counter_keys().await,
        ["a"],
        "the refused BATCH wrote nothing"
    );
}

#[tokio::test]
async fn a_table_mixing_counter_and_non_counter_columns_is_refused() {
    let (mut conn, _dir) = counters().await;
    let reply = conn
        .query("CREATE TABLE cov.bad_counter (k text PRIMARY KEY, c counter, t text)")
        .await;
    assert_refused(&reply, "CREATE TABLE mixing counters", MIX_REFUSED);
    // Nothing was created: the same name is free for a valid table.
    conn.ok("CREATE TABLE cov.bad_counter (k text PRIMARY KEY, t text)")
        .await;

    let reply = conn
        .query("CREATE TABLE cov.bad_key (k counter PRIMARY KEY, c counter)")
        .await;
    assert_refused(
        &reply,
        "CREATE TABLE with a counter key",
        "counter type is not supported for PRIMARY KEY column 'k'",
    );
}

/// Control: what Cassandra accepts still works, counter UPDATEs included.
#[tokio::test]
async fn counter_updates_and_counter_only_tables_still_work() {
    let (mut conn, _dir) = counters().await;
    conn.ok("UPDATE cov.counters SET c = c + 2, d = d + 1 WHERE k = 'x'")
        .await;
    conn.ok("CREATE TABLE cov.only_counters (k text, ck int, c counter, PRIMARY KEY (k, ck))")
        .await;
    assert_eq!(conn.counter_keys().await, ["a", "x"]);
}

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

//! A not-applied conditional write shows Cassandra's columns (t_05ab006c).
//!
//! Cassandra 5.0 answers a conditional INSERT/UPDATE/DELETE that did not apply
//! with `[applied]=false` plus:
//! - nothing else when the row does not exist;
//! - the whole current row for `IF EXISTS` / `IF NOT EXISTS`;
//! - only the conditioned columns, once each, for `IF <col> ...`.
//!
//! ferrosa sent every table column, with nulls for a missing row.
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

/// The column names of a one-row ROWS reply and that row's cells.
fn columns_and_row(reply: &Reply, what: &str) -> (Vec<String>, Vec<Option<Vec<u8>>>) {
    assert_eq!(reply.opcode, Opcode::Result, "{what}: expected a RESULT");
    let mut cur = &reply.body[..];
    assert_eq!(cur.get_i32(), KIND_ROWS, "{what}: ROWS");
    let flags = cur.get_i32();
    let cols = cur.get_i32() as usize;
    assert_eq!(flags & 0x0004, 0, "{what}: metadata present");
    if flags & 0x0002 != 0 {
        let n = cur.get_i32() as usize;
        cur.advance(n);
    }
    let global = flags & 0x0001 != 0;
    let skip_string = |cur: &mut &[u8]| {
        let n = cur.get_u16() as usize;
        cur.advance(n);
    };
    if global {
        skip_string(&mut cur);
        skip_string(&mut cur);
    }
    let mut names = Vec::with_capacity(cols);
    for _ in 0..cols {
        if !global {
            skip_string(&mut cur);
            skip_string(&mut cur);
        }
        let n = cur.get_u16() as usize;
        names.push(String::from_utf8(cur[..n].to_vec()).expect("utf8 name"));
        cur.advance(n);
        // Every column in these tables has a simple (one-u16) type option.
        let type_id = cur.get_u16();
        assert!(
            type_id < 0x20,
            "{what}: unexpected complex type {type_id:#x}"
        );
    }
    assert_eq!(cur.get_i32(), 1, "{what}: one row");
    let row = (0..cols)
        .map(|_| {
            let len = cur.get_i32();
            (len >= 0).then(|| {
                let v = cur[..len as usize].to_vec();
                cur.advance(len as usize);
                v
            })
        })
        .collect();
    (names, row)
}

/// `cov.accounts` holding one row, `acct-1`, owned by `alice2`.
async fn accounts() -> (Conn, tempfile::TempDir) {
    let (mut conn, dir) = Conn::open().await;
    conn.ok("CREATE KEYSPACE cov WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
        .await;
    conn.ok("CREATE TABLE cov.accounts (id text PRIMARY KEY, balance int, owner text)")
        .await;
    conn.ok("INSERT INTO cov.accounts (id, balance, owner) VALUES ('acct-1', 1000, 'alice2')")
        .await;
    (conn, dir)
}

fn not_applied(row: &[Option<Vec<u8>>], what: &str) {
    assert_eq!(
        row[0].as_deref(),
        Some(&[0u8][..]),
        "{what}: [applied]=false"
    );
}

#[tokio::test]
async fn if_exists_on_a_missing_row_shows_only_applied() {
    let (mut conn, _dir) = accounts().await;
    for cql in [
        "DELETE FROM cov.accounts WHERE id = 'nope' IF EXISTS",
        "UPDATE cov.accounts SET owner = 'ghost' WHERE id = 'nope' IF EXISTS",
        "UPDATE cov.accounts SET owner = 'ghost' WHERE id = 'nope' IF owner = 'x'",
        "DELETE FROM cov.accounts WHERE id = 'nope' IF balance = 1",
    ] {
        let reply = conn.ok(cql).await;
        let (names, row) = columns_and_row(&reply, cql);
        assert_eq!(names, ["[applied]"], "{cql}");
        not_applied(&row, cql);
    }
}

#[tokio::test]
async fn a_failed_column_condition_shows_only_the_conditioned_columns() {
    let (mut conn, _dir) = accounts().await;
    let cql = "UPDATE cov.accounts SET owner = 'eve' WHERE id = 'acct-1' IF owner = 'alice'";
    let (names, row) = columns_and_row(&conn.ok(cql).await, cql);
    assert_eq!(names, ["[applied]", "owner"], "{cql}");
    not_applied(&row, cql);
    assert_eq!(
        row[1].as_deref(),
        Some(&b"alice2"[..]),
        "{cql}: current owner"
    );

    // Several conditions: each column once, in IF-clause order.
    let cql = "DELETE FROM cov.accounts WHERE id = 'acct-1' \
               IF owner = 'x' AND balance = 1 AND owner != 'alice2'";
    let (names, row) = columns_and_row(&conn.ok(cql).await, cql);
    assert_eq!(names, ["[applied]", "owner", "balance"], "{cql}");
    not_applied(&row, cql);
    assert_eq!(row[2].as_deref(), Some(&1000i32.to_be_bytes()[..]), "{cql}");
}

/// Control: a failed IF NOT EXISTS still shows the whole current row, and an
/// applied condition shows `[applied]` alone.
#[tokio::test]
async fn if_not_exists_still_shows_the_whole_row() {
    let (mut conn, _dir) = accounts().await;
    let cql =
        "INSERT INTO cov.accounts (id, balance, owner) VALUES ('acct-1', 5, 'z') IF NOT EXISTS";
    let (mut names, row) = columns_and_row(&conn.ok(cql).await, cql);
    not_applied(&row, cql);
    names.sort();
    assert_eq!(names, ["[applied]", "balance", "id", "owner"], "{cql}");

    let cql = "UPDATE cov.accounts SET balance = 7 WHERE id = 'acct-1' IF owner = 'alice2'";
    let (names, row) = columns_and_row(&conn.ok(cql).await, cql);
    assert_eq!(names, ["[applied]"], "{cql}");
    assert_eq!(row[0].as_deref(), Some(&[1u8][..]), "{cql}: applied");
}

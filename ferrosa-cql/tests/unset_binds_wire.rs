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

//! A bound UNSET value leaves its column untouched (t_55203bf0).
//! The last test: a bound empty or null clustering value is refused
//! (t_2f8f982c).
//!
//! Native protocol v4 (§3, `[value]`): a bound value's length -1 is null and -2
//! is "not set". A not-set value in an INSERT or UPDATE means "this statement
//! does not write that column"; drivers use it to skip a column with one
//! prepared statement. Cassandra 5.0 leaves the cell as it was. Before this
//! change ferrosa decoded -2 as null, so the column was written null and the
//! stored value deleted.
//!
//! Harness level: the real TCP server, raw CQL v4 frames, a standalone node.
//! The defect lives in the opcode handlers' value decoding, so only a wire
//! test sees it. Every assertion reads the stored VALUE back.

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

/// One bound value on the wire.
enum Bound {
    Bytes(Vec<u8>),
    Null,
    Unset,
}

fn text(s: &str) -> Bound {
    Bound::Bytes(s.as_bytes().to_vec())
}

fn int(v: i32) -> Bound {
    Bound::Bytes(v.to_be_bytes().to_vec())
}

fn put_long_string(buf: &mut BytesMut, s: &str) {
    buf.put_i32(s.len() as i32);
    buf.put_slice(s.as_bytes());
}

fn put_values(buf: &mut BytesMut, values: &[Bound]) {
    buf.put_u16(values.len() as u16);
    for v in values {
        match v {
            Bound::Bytes(b) => {
                buf.put_i32(b.len() as i32);
                buf.put_slice(b);
            }
            Bound::Null => buf.put_i32(-1),
            Bound::Unset => buf.put_i32(-2),
        }
    }
}

struct Reply {
    opcode: Opcode,
    body: Vec<u8>,
}

impl Reply {
    fn error_text(&self) -> String {
        if self.opcode != Opcode::Error {
            return String::new();
        }
        let mut cur = &self.body[..];
        let code = cur.get_u32();
        let len = cur.get_u16() as usize;
        format!("[{code:#06x}] {}", String::from_utf8_lossy(&cur[..len]))
    }

    fn must_succeed(self, what: &str) -> Self {
        assert_eq!(
            self.opcode,
            Opcode::Result,
            "{what} failed: {}",
            self.error_text()
        );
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

    async fn ok(&mut self, cql: &str) -> Reply {
        let mut body = BytesMut::new();
        put_long_string(&mut body, cql);
        body.put_u16(0x0001);
        body.put_u8(0);
        self.round_trip(Opcode::Query, &body)
            .await
            .must_succeed(cql)
    }

    /// QUERY carrying positional bound values (flag 0x01).
    async fn query_values(&mut self, cql: &str, values: &[Bound]) -> Reply {
        let mut body = BytesMut::new();
        put_long_string(&mut body, cql);
        body.put_u16(0x0001);
        body.put_u8(0x01);
        put_values(&mut body, values);
        self.round_trip(Opcode::Query, &body).await
    }

    async fn prepare(&mut self, cql: &str) -> [u8; 16] {
        let mut body = BytesMut::new();
        put_long_string(&mut body, cql);
        let reply = self
            .round_trip(Opcode::Prepare, &body)
            .await
            .must_succeed(cql);
        let mut cur = &reply.body[..];
        assert_eq!(cur.get_i32(), KIND_PREPARED, "PREPARED result");
        assert_eq!(cur.get_u16(), 16, "prepared id length");
        let mut id = [0u8; 16];
        id.copy_from_slice(&cur[..16]);
        id
    }

    async fn execute(&mut self, id: &[u8; 16], values: &[Bound]) -> Reply {
        let mut body = BytesMut::new();
        body.put_u16(16);
        body.put_slice(id);
        body.put_u16(0x0001);
        body.put_u8(0x01);
        put_values(&mut body, values);
        self.round_trip(Opcode::Execute, &body).await
    }

    /// A logged BATCH of one prepared statement.
    async fn batch_one(&mut self, id: &[u8; 16], values: &[Bound]) -> Reply {
        let mut body = BytesMut::new();
        body.put_u8(0); // LOGGED
        body.put_u16(1);
        body.put_u8(1); // kind: prepared id
        body.put_u16(16);
        body.put_slice(id);
        put_values(&mut body, values);
        body.put_u16(0x0001);
        body.put_u8(0);
        self.round_trip(Opcode::Batch, &body).await
    }

    /// `(a, b)` of row `k`, as text; `None` for a null cell. Panics if absent.
    async fn ab(&mut self, k: i32) -> (Option<String>, Option<String>) {
        let reply = self
            .ok(&format!("SELECT a, b FROM cov.nu WHERE k = {k}"))
            .await;
        let rows = decode_rows(&reply.body);
        assert_eq!(rows.len(), 1, "row {k} must exist");
        let cell = |c: &Option<Vec<u8>>| {
            c.as_ref()
                .map(|b| String::from_utf8(b.clone()).expect("utf8"))
        };
        (cell(&rows[0][0]), cell(&rows[0][1]))
    }
}

fn read_string(cur: &mut &[u8]) {
    let n = cur.get_u16() as usize;
    cur.advance(n);
}

/// Rows of a ROWS result whose columns are all simple types.
fn decode_rows(body: &[u8]) -> Vec<Vec<Option<Vec<u8>>>> {
    let mut cur = body;
    assert_eq!(cur.get_i32(), KIND_ROWS, "expected a ROWS result");
    let flags = cur.get_i32();
    let cols = cur.get_i32() as usize;
    if flags & 0x0002 != 0 {
        let n = cur.get_i32() as usize;
        cur.advance(n);
    }
    if flags & 0x0004 == 0 {
        let global = flags & 0x0001 != 0;
        if global {
            read_string(&mut cur);
            read_string(&mut cur);
        }
        for _ in 0..cols {
            if !global {
                read_string(&mut cur);
                read_string(&mut cur);
            }
            read_string(&mut cur);
            cur.advance(2);
        }
    }
    let n_rows = cur.get_i32() as usize;
    (0..n_rows)
        .map(|_| {
            (0..cols)
                .map(|_| {
                    let len = cur.get_i32();
                    (len >= 0).then(|| {
                        let v = cur[..len as usize].to_vec();
                        cur.advance(len as usize);
                        v
                    })
                })
                .collect()
        })
        .collect()
}

/// `cov.nu` with row 1 = ('a0', 'b0').
async fn seeded() -> (Conn, tempfile::TempDir) {
    let (mut conn, dir) = Conn::open().await;
    conn.ok("CREATE KEYSPACE cov WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': '1'}")
        .await;
    conn.ok("CREATE TABLE cov.nu (k int PRIMARY KEY, a text, b text)")
        .await;
    conn.ok("INSERT INTO cov.nu (k, a, b) VALUES (1, 'a0', 'b0')")
        .await;
    (conn, dir)
}

fn some(s: &str) -> Option<String> {
    Some(s.to_string())
}

/// The board repro. RED before the fix: b read back null.
#[tokio::test]
async fn a_prepared_insert_leaves_an_unset_column_untouched() {
    let (mut conn, _dir) = seeded().await;
    let id = conn
        .prepare("INSERT INTO cov.nu (k, a, b) VALUES (?, ?, ?)")
        .await;
    conn.execute(&id, &[int(1), text("hjrp"), Bound::Unset])
        .await
        .must_succeed("EXECUTE with b unset");
    assert_eq!(conn.ab(1).await, (some("hjrp"), some("b0")));
}

#[tokio::test]
async fn a_prepared_update_leaves_an_unset_column_untouched() {
    let (mut conn, _dir) = seeded().await;
    let id = conn
        .prepare("UPDATE cov.nu SET a = ?, b = ? WHERE k = ?")
        .await;
    conn.execute(&id, &[Bound::Unset, text("b1"), int(1)])
        .await
        .must_succeed("EXECUTE with a unset");
    assert_eq!(conn.ab(1).await, (some("a0"), some("b1")));
}

#[tokio::test]
async fn a_query_with_values_leaves_an_unset_column_untouched() {
    let (mut conn, _dir) = seeded().await;
    conn.query_values(
        "INSERT INTO cov.nu (k, a, b) VALUES (?, ?, ?)",
        &[int(1), Bound::Unset, text("b2")],
    )
    .await
    .must_succeed("QUERY with a unset");
    assert_eq!(conn.ab(1).await, (some("a0"), some("b2")));
}

#[tokio::test]
async fn a_batched_prepared_insert_leaves_an_unset_column_untouched() {
    let (mut conn, _dir) = seeded().await;
    let id = conn
        .prepare("INSERT INTO cov.nu (k, a, b) VALUES (?, ?, ?)")
        .await;
    conn.batch_one(&id, &[int(1), text("a3"), Bound::Unset])
        .await
        .must_succeed("BATCH with b unset");
    assert_eq!(conn.ab(1).await, (some("a3"), some("b0")));
}

/// Every SET value unset: the statement writes nothing and succeeds.
#[tokio::test]
async fn an_update_with_every_value_unset_writes_nothing() {
    let (mut conn, _dir) = seeded().await;
    let id = conn
        .prepare("UPDATE cov.nu SET a = ?, b = ? WHERE k = ?")
        .await;
    conn.execute(&id, &[Bound::Unset, Bound::Unset, int(1)])
        .await
        .must_succeed("EXECUTE with every value unset");
    assert_eq!(conn.ab(1).await, (some("a0"), some("b0")));
}

/// A value length below -2 is malformed: refused, not read as null.
#[tokio::test]
async fn a_value_length_below_minus_two_is_refused() {
    let (mut conn, _dir) = seeded().await;
    let id = conn
        .prepare("INSERT INTO cov.nu (k, a, b) VALUES (?, ?, ?)")
        .await;
    let mut body = BytesMut::new();
    body.put_u16(16);
    body.put_slice(&id);
    body.put_u16(0x0001);
    body.put_u8(0x01);
    put_values(&mut body, &[int(1), text("a6")]);
    // Patch the value count to 3 and append a third value of length -3.
    body[16 + 2 + 2 + 1..16 + 2 + 2 + 1 + 2].copy_from_slice(&3u16.to_be_bytes());
    body.put_i32(-3);
    let reply = conn.round_trip(Opcode::Execute, &body).await;
    assert_eq!(reply.opcode, Opcode::Error, "length -3 must be refused");
    assert!(
        reply.error_text().contains("-3"),
        "the refusal names the length: {}",
        reply.error_text()
    );
    assert_eq!(conn.ab(1).await, (some("a0"), some("b0")));
}

/// Control: a bound NULL still writes null (unset is not null).
#[tokio::test]
async fn a_bound_null_still_deletes_the_cell() {
    let (mut conn, _dir) = seeded().await;
    let id = conn
        .prepare("INSERT INTO cov.nu (k, a, b) VALUES (?, ?, ?)")
        .await;
    conn.execute(&id, &[int(1), text("a4"), Bound::Null])
        .await
        .must_succeed("EXECUTE with b null");
    assert_eq!(conn.ab(1).await, (some("a4"), None));
}

/// An unset key has no meaning: refused by name, and nothing is written.
#[tokio::test]
async fn an_unset_primary_key_is_refused_by_name() {
    let (mut conn, _dir) = seeded().await;
    let id = conn.prepare("UPDATE cov.nu SET a = ? WHERE k = ?").await;
    let reply = conn.execute(&id, &[text("a5"), Bound::Unset]).await;
    assert_eq!(reply.opcode, Opcode::Error, "an unset key must be refused");
    let msg = reply.error_text();
    assert!(
        msg.contains("unset") && msg.contains('k'),
        "the refusal names the unset column: {msg}"
    );
    assert_eq!(conn.ab(1).await, (some("a0"), some("b0")));
}

/// `cov.ck` with rows ('a'), ('b'), ('c') in partition 1.
async fn clustered() -> (Conn, tempfile::TempDir) {
    let (mut conn, dir) = seeded().await;
    conn.ok("CREATE TABLE cov.ck (k int, c text, v text, PRIMARY KEY (k, c))")
        .await;
    for c in ["a", "b", "c"] {
        conn.ok(&format!(
            "INSERT INTO cov.ck (k, c, v) VALUES (1, '{c}', 'v')"
        ))
        .await;
    }
    (conn, dir)
}

impl Conn {
    async fn ck_rows(&mut self) -> usize {
        let reply = self.ok("SELECT c FROM cov.ck WHERE k = 1").await;
        decode_rows(&reply.body).len()
    }
}

/// A bound `''` or null for the only clustering column used to delete the
/// whole partition (t_2f8f982c). It is refused by name; the other rows stay.
#[tokio::test]
async fn a_prepared_delete_of_an_empty_or_null_key_keeps_the_partition() {
    let (mut conn, _dir) = clustered().await;
    let id = conn
        .prepare("DELETE FROM cov.ck WHERE k = ? AND c = ?")
        .await;
    for (what, c) in [("''", text("")), ("null", Bound::Null)] {
        let executed = conn.execute(&id, &[int(1), c]).await;
        assert_eq!(executed.opcode, Opcode::Error, "EXECUTE with c = {what}");
        assert!(
            executed.error_text().contains("'c'"),
            "{}",
            executed.error_text()
        );
    }
    let batched = conn.batch_one(&id, &[int(1), text("")]).await;
    assert_eq!(batched.opcode, Opcode::Error, "BATCH with c = ''");
    assert!(
        batched.error_text().contains("'c'"),
        "{}",
        batched.error_text()
    );
    assert_eq!(conn.ck_rows().await, 3);

    conn.execute(&id, &[int(1), text("b")])
        .await
        .must_succeed("EXECUTE with c = 'b'");
    assert_eq!(conn.ck_rows().await, 2, "a named row is still deleted");
}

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

//! `USING DEADLINE` and conditional batches as a driver sends them: prepared,
//! bound, and through the BATCH opcode.
//!
//! The deadline rule itself is tested in `ferrosa-cluster` (Accord) and in
//! `local_lwt::tests::deadline` (standalone). These tests hold down the
//! connection layer, where a marker bound in the wrong order or a dropped
//! clause would silently turn a bounded write into an unbounded one.

#![cfg(feature = "test-util")]

use std::time::Duration;

use bytes::{Buf, BufMut, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

use ferrosa_cql::frame::*;
use ferrosa_cql::server::{CqlServer, ServerConfig};

const IO_TIMEOUT: Duration = Duration::from_secs(10);
const KIND_ROWS: i32 = 2;
const KIND_PREPARED: i32 = 4;
const BIGINT: u16 = 0x0002;
const FLAG: &str = "[deadline_exceeded]";

/// One bound `[value]`.
#[derive(Clone)]
enum Value {
    Text(&'static str),
    Int(i32),
    Bigint(i64),
    Null,
    Unset,
}
use Value::{Bigint, Int, Null, Text, Unset};

impl Value {
    fn put(&self, buf: &mut BytesMut) {
        let bytes = match self {
            Text(s) => s.as_bytes().to_vec(),
            Int(n) => n.to_be_bytes().to_vec(),
            Bigint(n) => n.to_be_bytes().to_vec(),
            Null => return buf.put_i32(-1),
            Unset => return buf.put_i32(-2),
        };
        buf.put_i32(bytes.len() as i32);
        buf.put_slice(&bytes);
    }
}

fn put_values(buf: &mut BytesMut, values: &[Value]) {
    buf.put_u16(values.len() as u16);
    values.iter().for_each(|v| v.put(buf));
}

fn at(offset_ms: i64) -> i64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after epoch");
    i64::try_from(now.as_millis()).expect("fits") + offset_ms
}

fn take_string(cur: &mut &[u8]) -> String {
    let n = cur.get_u16() as usize;
    let s = String::from_utf8_lossy(&cur[..n]).into_owned();
    cur.advance(n);
    s
}

/// `(name, type id)` per column; every type used here is a simple one.
fn take_metadata(cur: &mut &[u8], prepared: bool) -> Vec<(String, u16)> {
    let flags = cur.get_i32();
    let count = cur.get_i32();
    if prepared {
        let pk = cur.get_i32() as usize;
        cur.advance(pk * 2);
    }
    if flags & 1 != 0 {
        take_string(cur);
        take_string(cur);
    }
    (0..count)
        .map(|_| (take_string(cur), cur.get_u16()))
        .collect()
}

struct Conn {
    stream: TcpStream,
    _dir: tempfile::TempDir,
}

/// The first row of a Rows reply, by column name.
type FirstRow = Vec<(String, Option<Vec<u8>>)>;

impl Conn {
    async fn open() -> Self {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let state = ferrosa_cql::test_util::standalone_for_test(dir.path());
        let config = ServerConfig {
            bind_addr: "127.0.0.1:0".parse().expect("addr"),
            auth_disabled: true,
            ..ServerConfig::default()
        };
        let addr = CqlServer::new(config, state)
            .start_background()
            .await
            .expect("server starts");
        let stream = TcpStream::connect(addr).await.expect("connect");
        let mut conn = Self { stream, _dir: dir };
        let mut body = BytesMut::new();
        body.put_u16(1);
        for s in ["CQL_VERSION", "3.0.0"] {
            body.put_u16(s.len() as u16);
            body.put_slice(s.as_bytes());
        }
        let (opcode, _) = conn.round_trip(Opcode::Startup, &body).await;
        assert_eq!(opcode, Opcode::Ready);
        for cql in [
            "CREATE KEYSPACE dl WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
            "CREATE TABLE dl.t (s text, e text, v text, n int, PRIMARY KEY (s, e))",
            "INSERT INTO dl.t (s, e, v, n) VALUES ('a', 'root', 'r0', 0)",
        ] {
            conn.query(cql, &[]).await.unwrap_or_else(|e| panic!("{cql}: {e}"));
        }
        conn
    }

    async fn round_trip(&mut self, opcode: Opcode, body: &[u8]) -> (Opcode, Vec<u8>) {
        let header = FrameHeader {
            version: 4,
            flags: 0,
            stream_id: 1,
            opcode,
            length: body.len() as u32,
        };
        let mut buf = BytesMut::new();
        header.encode(&mut buf);
        buf.extend_from_slice(body);
        self.stream.write_all(&buf).await.expect("write");
        let read = async {
            let mut head = vec![0u8; HEADER_SIZE];
            self.stream.read_exact(&mut head).await.expect("header");
            let header = FrameHeader::decode(&head).expect("decode header");
            let mut body = vec![0u8; header.length as usize];
            self.stream.read_exact(&mut body).await.expect("body");
            (header.opcode, body)
        };
        timeout(IO_TIMEOUT, read).await.expect("reply in time")
    }

    async fn call(&mut self, opcode: Opcode, body: &[u8]) -> Result<Vec<u8>, String> {
        let (opcode, body) = self.round_trip(opcode, body).await;
        if opcode == Opcode::Error {
            return Err(String::from_utf8_lossy(&body[6..]).into_owned());
        }
        assert_eq!(opcode, Opcode::Result);
        Ok(body)
    }

    async fn query(&mut self, cql: &str, values: &[Value]) -> Result<Vec<u8>, String> {
        let mut body = BytesMut::new();
        body.put_i32(cql.len() as i32);
        body.put_slice(cql.as_bytes());
        body.put_u16(1);
        body.put_u8(u8::from(!values.is_empty()));
        if !values.is_empty() {
            put_values(&mut body, values);
        }
        self.call(Opcode::Query, &body).await
    }

    async fn prepare(&mut self, cql: &str) -> ([u8; 16], Vec<(String, u16)>) {
        let mut body = BytesMut::new();
        body.put_i32(cql.len() as i32);
        body.put_slice(cql.as_bytes());
        let reply = self
            .call(Opcode::Prepare, &body)
            .await
            .unwrap_or_else(|e| panic!("PREPARE {cql}: {e}"));
        let mut cur = &reply[..];
        assert_eq!(cur.get_i32(), KIND_PREPARED);
        assert_eq!(cur.get_u16(), 16);
        let id = cur[..16].try_into().expect("id");
        cur.advance(16);
        (id, take_metadata(&mut cur, true))
    }

    async fn execute(&mut self, id: &[u8; 16], values: &[Value]) -> Result<Vec<u8>, String> {
        let mut body = BytesMut::new();
        body.put_u16(16);
        body.put_slice(id);
        body.put_u16(1);
        body.put_u8(1);
        put_values(&mut body, values);
        self.call(Opcode::Execute, &body).await
    }

    /// The BATCH opcode with prepared members.
    async fn batch(&mut self, members: &[([u8; 16], Vec<Value>)]) -> Result<Vec<u8>, String> {
        let mut body = BytesMut::new();
        body.put_u8(0); // LOGGED
        body.put_u16(members.len() as u16);
        for (id, values) in members {
            body.put_u8(1); // prepared
            body.put_u16(16);
            body.put_slice(id);
            put_values(&mut body, values);
        }
        body.put_u16(1);
        self.call(Opcode::Batch, &body).await
    }

    /// `SELECT v` of one row, `None` when the row is absent.
    async fn v(&mut self, e: &str) -> Option<String> {
        let cql = format!("SELECT v FROM dl.t WHERE s = 'a' AND e = '{e}'");
        let row = first_row(&self.query(&cql, &[]).await.expect("select"))?;
        row[0]
            .1
            .as_ref()
            .map(|b| String::from_utf8_lossy(b).into_owned())
    }
}

fn first_row(body: &[u8]) -> Option<FirstRow> {
    let mut cur = body;
    assert_eq!(cur.get_i32(), KIND_ROWS);
    let columns = take_metadata(&mut cur, false);
    if cur.get_i32() == 0 {
        return None;
    }
    let cells = columns.into_iter().map(|(name, _)| {
        let len = cur.get_i32();
        let cell = (len >= 0).then(|| {
            let bytes = cur[..len as usize].to_vec();
            cur.advance(len as usize);
            bytes
        });
        (name, cell)
    });
    Some(cells.collect())
}

/// `([applied], [deadline_exceeded])` of a conditional reply.
fn verdict(reply: &[u8]) -> (bool, Option<bool>) {
    let row = first_row(reply).expect("one row");
    let flag = |name: &str| {
        row.iter()
            .find(|(n, _)| n == name)
            .map(|(_, cell)| cell.as_deref() == Some(&[1u8][..]))
    };
    (flag("[applied]").expect("[applied]"), flag(FLAG))
}

const APPLIED: (bool, Option<bool>) = (true, Some(false));
const MISSED: (bool, Option<bool>) = (false, Some(true));

#[tokio::test]
async fn a_prepared_deadline_is_bound_in_its_place_for_every_statement() {
    let mut c = Conn::open().await;
    let (id, binds) = c
        .prepare("INSERT INTO dl.t (s, e, v) VALUES (?, ?, ?) IF NOT EXISTS USING DEADLINE ?")
        .await;
    assert_eq!(binds[3], ("[deadline]".to_string(), BIGINT));
    let row = |deadline| vec![Text("a"), Text("new"), Text("x"), Bigint(deadline)];
    let late = c.execute(&id, &row(at(-1))).await.expect("insert");
    assert_eq!(verdict(&late), MISSED);
    assert_eq!(c.v("new").await, None);
    let timely = c.execute(&id, &row(at(60_000))).await.expect("insert");
    assert_eq!(verdict(&timely), APPLIED);
    assert_eq!(c.v("new").await.as_deref(), Some("x"));

    // TTL binds before the deadline, and both before SET.
    let (id, binds) = c
        .prepare("UPDATE dl.t USING TTL ? AND DEADLINE ? SET v = ? WHERE s = ? AND e = ? IF v = ?")
        .await;
    let names: Vec<_> = binds.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(names, ["[ttl]", "[deadline]", "v", "s", "e", "v"]);
    let row = |deadline| {
        vec![
            Int(1000),
            Bigint(deadline),
            Text("r1"),
            Text("a"),
            Text("root"),
            Text("r0"),
        ]
    };
    let late = c.execute(&id, &row(at(-1))).await.expect("update");
    assert_eq!(verdict(&late), MISSED);
    assert_eq!(c.v("root").await.as_deref(), Some("r0"));
    let timely = c.execute(&id, &row(at(60_000))).await.expect("update");
    assert_eq!(verdict(&timely), APPLIED);
    assert_eq!(c.v("root").await.as_deref(), Some("r1"));

    let (id, binds) = c
        .prepare("DELETE FROM dl.t USING DEADLINE ? WHERE s = ? AND e = ? IF v = ?")
        .await;
    let names: Vec<_> = binds.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(names, ["[deadline]", "s", "e", "v"]);
    let row = |deadline| vec![Bigint(deadline), Text("a"), Text("root"), Text("r1")];
    let late = c.execute(&id, &row(at(-1))).await.expect("delete");
    assert_eq!(verdict(&late), MISSED);
    assert_eq!(c.v("root").await.as_deref(), Some("r1"));
    let timely = c.execute(&id, &row(at(60_000))).await.expect("delete");
    assert_eq!(verdict(&timely), APPLIED);
    assert_eq!(c.v("root").await, None);
}

/// A clause may be left out by binding "unset"; a deadline may not. Dropping
/// one would turn a bounded write into an unbounded one.
#[tokio::test]
async fn an_unusable_deadline_is_refused_not_dropped() {
    let mut c = Conn::open().await;
    let update = "UPDATE dl.t USING DEADLINE ? SET v = 'x' WHERE s = 'a' AND e = 'root' IF EXISTS";
    let insert = "INSERT INTO dl.t (s, e, v) VALUES ('a', 'y', 'x') IF NOT EXISTS USING DEADLINE ?";
    let delete = "DELETE FROM dl.t USING DEADLINE ? WHERE s = 'a' AND e = 'root' IF EXISTS";
    let batch = format!("BEGIN BATCH USING DEADLINE ? {insert}; APPLY BATCH")
        .replace(" IF NOT EXISTS USING DEADLINE ?", " IF NOT EXISTS");
    for cql in [update, insert, delete, &batch] {
        let (id, _) = c.prepare(cql).await;
        for absent in [Null, Unset, Bigint(0), Bigint(-5), Bigint(i64::MAX)] {
            let err = c.execute(&id, &[absent]).await.expect_err(cql);
            assert!(err.contains("USING DEADLINE"), "{cql}: {err}");
        }
    }
    assert_eq!(c.v("root").await.as_deref(), Some("r0"));
    assert_eq!(c.v("y").await, None);
}

#[tokio::test]
async fn a_query_with_bound_values_honours_the_deadline() {
    let mut c = Conn::open().await;
    let cql = "UPDATE dl.t USING DEADLINE ? SET v = ? WHERE s = 'a' AND e = 'root' IF v = ?";
    let run = |deadline| [Bigint(deadline), Text("q"), Text("r0")];
    let late = c.query(cql, &run(at(-1))).await.expect("query");
    assert_eq!(verdict(&late), MISSED);
    let timely = c.query(cql, &run(at(60_000))).await.expect("query");
    assert_eq!(verdict(&timely), APPLIED);
    assert_eq!(c.v("root").await.as_deref(), Some("q"));
}

/// The guarded switch as one prepared text batch: the batch's own marker first,
/// then each member's in order.
#[tokio::test]
async fn a_prepared_text_batch_binds_its_deadline_then_its_members() {
    let mut c = Conn::open().await;
    let (id, binds) = c
        .prepare(
            "BEGIN BATCH USING DEADLINE ? \
             UPDATE dl.t SET v = ?, n = ? WHERE s = ? AND e = ? IF v = ?; \
             INSERT INTO dl.t (s, e, v) VALUES (?, ?, ?) IF NOT EXISTS; \
             INSERT INTO dl.t (s, e, v) VALUES (?, ?, ?); \
             APPLY BATCH",
        )
        .await;
    let names: Vec<_> = binds.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(
        names,
        [
            "[deadline]",
            "v",
            "n",
            "s",
            "e",
            "v",
            "s",
            "e",
            "v",
            "s",
            "e",
            "v"
        ]
    );
    let switch = |deadline, expect| {
        vec![
            Bigint(deadline),
            Text("r1"),
            Int(1),
            Text("a"),
            Text("root"),
            Text(expect),
            Text("a"),
            Text("receipt"),
            Text("ok"),
            Text("a"),
            Text("audit"),
            Text("who"),
        ]
    };
    for (deadline, expect, want) in [
        (at(-1), "r0", MISSED),
        (at(60_000), "stale", (false, Some(false))),
    ] {
        let reply = c.execute(&id, &switch(deadline, expect)).await;
        assert_eq!(verdict(&reply.expect("batch")), want);
        assert_eq!(c.v("root").await.as_deref(), Some("r0"));
        assert_eq!(c.v("receipt").await, None);
        assert_eq!(c.v("audit").await, None);
    }
    let reply = c.execute(&id, &switch(at(60_000), "r0")).await;
    assert_eq!(verdict(&reply.expect("batch")), APPLIED);
    assert_eq!(c.v("root").await.as_deref(), Some("r1"));
    assert_eq!(c.v("receipt").await.as_deref(), Some("ok"));
    assert_eq!(c.v("audit").await.as_deref(), Some("who"));
}

/// A driver batch (opcode 0x0D) has no batch-level clause: a member carries the
/// deadline and it bounds the whole batch.
#[tokio::test]
async fn a_member_deadline_bounds_a_driver_batch() {
    let mut c = Conn::open().await;
    let (root, _) = c
        .prepare("UPDATE dl.t USING DEADLINE ? SET v = ? WHERE s = ? AND e = ? IF v = ?")
        .await;
    let (audit, _) = c
        .prepare("INSERT INTO dl.t (s, e, v) VALUES (?, ?, ?)")
        .await;
    let batch = |deadline| {
        let root_values = vec![
            Bigint(deadline),
            Text("r1"),
            Text("a"),
            Text("root"),
            Text("r0"),
        ];
        let audit_values = vec![Text("a"), Text("audit"), Text("who")];
        [(root, root_values), (audit, audit_values)]
    };
    let late = c.batch(&batch(at(-1))).await.expect("batch");
    assert_eq!(verdict(&late), MISSED);
    assert_eq!(c.v("audit").await, None);
    let timely = c.batch(&batch(at(60_000))).await.expect("batch");
    assert_eq!(verdict(&timely), APPLIED);
    assert_eq!(c.v("root").await.as_deref(), Some("r1"));
    assert_eq!(c.v("audit").await.as_deref(), Some("who"));
}

/// Markers of a batch over two tables cannot be described in one PREPARE reply.
/// It used to answer "no markers" and then run with them unbound.
#[tokio::test]
async fn a_prepared_batch_with_markers_over_two_tables_is_refused() {
    let mut c = Conn::open().await;
    c.query("CREATE TABLE dl.u (s text PRIMARY KEY, v text)", &[])
        .await
        .expect("ddl");
    let cql = "BEGIN BATCH INSERT INTO dl.t (s, e, v) VALUES (?, 'x', 'y'); \
               INSERT INTO dl.u (s, v) VALUES (?, 'y'); APPLY BATCH";
    let mut body = BytesMut::new();
    body.put_i32(cql.len() as i32);
    body.put_slice(cql.as_bytes());
    let err = c.call(Opcode::Prepare, &body).await.expect_err("refused");
    assert!(err.contains("bind-marker"), "{err}");
}

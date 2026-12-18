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

//! A built-in aggregate's declared result type matches the bytes it sends
//! (t_c8e4a581).
//!
//! `SELECT count(*), min(age), max(age), sum(age), avg(age)` declared `avg` as
//! `double` in the ROWS metadata while the value was encoded in the column's
//! type (4 bytes for an `int`), so a driver that decodes by the metadata (the
//! scylla driver, gocql, the DataStax drivers) could not read the row at all.
//! Cassandra 5.0 types `avg(T)` as `T` for every numeric `T` (integer avg
//! truncates), which is what ferrosa now declares and sends.
//!
//! Harness level: the real TCP server, raw CQL v4 frames, a standalone node.
//! Metadata and value bytes are only visible together on the wire. The checks
//! cover unprepared QUERY, the PREPARE result metadata (what strict drivers
//! decode EXECUTE results with) and EXECUTE.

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

const T_BIGINT: u16 = 0x0002;
const T_DOUBLE: u16 = 0x0007;
const T_FLOAT: u16 = 0x0008;
const T_INT: u16 = 0x0009;
const T_SMALLINT: u16 = 0x0013;
const T_TINYINT: u16 = 0x0014;

/// The byte width a fixed-width CQL type's value must have, or `None` for a
/// variable-width type.
fn fixed_width(type_id: u16) -> Option<usize> {
    match type_id {
        T_BIGINT | 0x0005 | T_DOUBLE | 0x000B => Some(8),
        T_FLOAT | T_INT => Some(4),
        T_SMALLINT => Some(2),
        T_TINYINT | 0x0004 => Some(1),
        _ => None,
    }
}

struct Reply {
    opcode: Opcode,
    body: Vec<u8>,
}

impl Reply {
    fn must_succeed(self, what: &str) -> Self {
        if self.opcode == Opcode::Error {
            let mut cur = &self.body[..];
            let code = cur.get_u32();
            let len = cur.get_u16() as usize;
            panic!(
                "{what} failed: [{code:#06x}] {}",
                String::from_utf8_lossy(&cur[..len])
            );
        }
        assert_eq!(self.opcode, Opcode::Result, "{what}: unexpected opcode");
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
        body.put_i32(cql.len() as i32);
        body.put_slice(cql.as_bytes());
        body.put_u16(0x0001);
        body.put_u8(0);
        self.round_trip(Opcode::Query, &body)
            .await
            .must_succeed(cql)
    }

    /// PREPARE: the prepared id and the declared result column types.
    async fn prepare(&mut self, cql: &str) -> ([u8; 16], Vec<u16>) {
        let mut body = BytesMut::new();
        body.put_i32(cql.len() as i32);
        body.put_slice(cql.as_bytes());
        let reply = self
            .round_trip(Opcode::Prepare, &body)
            .await
            .must_succeed(cql);
        let mut cur = &reply.body[..];
        assert_eq!(cur.get_i32(), KIND_PREPARED, "PREPARED result");
        assert_eq!(cur.get_u16(), 16, "prepared id length");
        let mut id = [0u8; 16];
        id.copy_from_slice(&cur[..16]);
        cur.advance(16);
        let _bind_types = column_types(&mut cur, true);
        (id, column_types(&mut cur, false))
    }

    async fn execute(&mut self, id: &[u8; 16]) -> Reply {
        let mut body = BytesMut::new();
        body.put_u16(16);
        body.put_slice(id);
        body.put_u16(0x0001);
        body.put_u8(0);
        self.round_trip(Opcode::Execute, &body)
            .await
            .must_succeed("EXECUTE")
    }
}

fn skip_string(cur: &mut &[u8]) {
    let n = cur.get_u16() as usize;
    cur.advance(n);
}

/// Column type ids of a metadata block. `prepared` is the PREPARED bind
/// metadata, which carries partition-key indexes and no paging state.
fn column_types(cur: &mut &[u8], prepared: bool) -> Vec<u16> {
    let flags = cur.get_i32();
    let cols = cur.get_i32() as usize;
    if prepared {
        let pk = cur.get_i32() as usize;
        cur.advance(2 * pk);
    } else if flags & 0x0002 != 0 {
        let n = cur.get_i32() as usize;
        cur.advance(n);
    }
    if flags & 0x0004 != 0 {
        return Vec::new();
    }
    let global = flags & 0x0001 != 0;
    if global {
        skip_string(cur);
        skip_string(cur);
    }
    (0..cols)
        .map(|_| {
            if !global {
                skip_string(cur);
                skip_string(cur);
            }
            skip_string(cur);
            let id = cur.get_u16();
            assert!(id < 0x0020, "simple types only in this test, got {id:#06x}");
            id
        })
        .collect()
}

/// `(declared types, cells of the single row)` of a ROWS result.
fn one_row(body: &[u8]) -> (Vec<u16>, Vec<Option<Vec<u8>>>) {
    let mut cur = body;
    assert_eq!(cur.get_i32(), KIND_ROWS, "expected a ROWS result");
    let types = column_types(&mut cur, false);
    assert_eq!(cur.get_i32(), 1, "one aggregate row");
    let cells = types
        .iter()
        .map(|_| {
            let len = cur.get_i32();
            (len >= 0).then(|| {
                let v = cur[..len as usize].to_vec();
                cur.advance(len as usize);
                v
            })
        })
        .collect();
    (types, cells)
}

/// Every declared fixed-width type matches the width of the bytes sent.
fn assert_decodable(what: &str, types: &[u16], cells: &[Option<Vec<u8>>]) {
    for (i, (ty, cell)) in types.iter().zip(cells).enumerate() {
        let (Some(width), Some(bytes)) = (fixed_width(*ty), cell) else {
            continue;
        };
        assert_eq!(
            bytes.len(),
            width,
            "{what}: column {i} declared {ty:#06x} ({width} bytes) but sent {} bytes",
            bytes.len()
        );
    }
}

async fn people() -> (Conn, tempfile::TempDir) {
    let (mut conn, dir) = Conn::open().await;
    conn.ok("CREATE KEYSPACE cov WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
        .await;
    conn.ok(
        "CREATE TABLE cov.people (id int PRIMARY KEY, age int, big bigint, \
         small smallint, tiny tinyint, f float, d double)",
    )
    .await;
    for (id, age) in [(1, 30), (2, 41), (3, 26)] {
        conn.ok(&format!(
            "INSERT INTO cov.people (id, age, big, small, tiny, f, d) \
             VALUES ({id}, {age}, {age}, {age}, {age}, {age}.5, {age}.5)"
        ))
        .await;
    }
    (conn, dir)
}

const BENCH_QUERY: &str = "SELECT count(*), min(age), max(age), sum(age), avg(age) FROM cov.people";

/// The bench's exact query: every column decodes, and avg(int) is the
/// truncated integer mean, typed int, as Cassandra returns it.
#[tokio::test]
async fn the_bench_aggregate_row_decodes_by_its_metadata() {
    let (mut conn, _dir) = people().await;
    let reply = conn.ok(BENCH_QUERY).await;
    let (types, cells) = one_row(&reply.body);
    assert_decodable("QUERY", &types, &cells);
    assert_eq!(types, [T_BIGINT, T_INT, T_INT, T_INT, T_INT]);
    let avg = cells[4].as_deref().expect("avg is not null");
    assert_eq!(avg, 32i32.to_be_bytes(), "avg(30, 41, 26) = 97 / 3 = 32");
}

/// avg(T) is typed T for every numeric T, and the value matches.
#[tokio::test]
async fn avg_is_typed_as_its_argument_for_each_numeric_type() {
    let (mut conn, _dir) = people().await;
    let reply = conn
        .ok("SELECT avg(big), avg(small), avg(tiny), avg(f), avg(d) FROM cov.people")
        .await;
    let (types, cells) = one_row(&reply.body);
    assert_decodable("QUERY", &types, &cells);
    assert_eq!(types, [T_BIGINT, T_SMALLINT, T_TINYINT, T_FLOAT, T_DOUBLE]);
    let mean = (30.5 + 41.5 + 26.5) / 3.0;
    assert_eq!(cells[0].as_deref(), Some(&32i64.to_be_bytes()[..]));
    assert_eq!(cells[1].as_deref(), Some(&32i16.to_be_bytes()[..]));
    assert_eq!(cells[2].as_deref(), Some(&32i8.to_be_bytes()[..]));
    assert_eq!(cells[3].as_deref(), Some(&(mean as f32).to_be_bytes()[..]));
    assert_eq!(cells[4].as_deref(), Some(&f64::to_be_bytes(mean)[..]));
}

/// A strict driver decodes EXECUTE results with the PREPARE metadata, so it
/// must declare the same types the EXECUTE row carries.
#[tokio::test]
async fn prepared_aggregate_metadata_matches_the_executed_row() {
    let (mut conn, _dir) = people().await;
    let (id, prepared_types) = conn.prepare(BENCH_QUERY).await;
    let reply = conn.execute(&id).await;
    let (types, cells) = one_row(&reply.body);
    assert_decodable("EXECUTE", &types, &cells);
    assert_decodable("PREPARE metadata", &prepared_types, &cells);
    assert_eq!(
        prepared_types, types,
        "PREPARE and EXECUTE declare the same"
    );
}

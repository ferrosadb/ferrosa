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

//! Per-request CPU of the CQL front end, counted (t_8cac6a73).
//!
//! A lab profile of the CQL front end put four per-request costs on every
//! prepared EXECUTE: registering the statement in the `active_queries` map,
//! re-parsing schema type names, an extra copy in compressed v5 frame encode,
//! and SipHash maps. Each test below drives the REAL connection loop
//! (`serve_connection` over an in-memory pipe, on a current-thread runtime, as
//! the `request_path_alloc` bench does) and counts the cost per request, so a
//! regression shows up as a number rather than as a profile share.
//!
//! Allocation counts come from `allocation_counter`, which replaces the global
//! allocator in this binary and counts the calling thread: client and server
//! both run on it. The client side is written to reuse its buffers, and each
//! allocation test is a DIFFERENCE between two connections that differ only
//! in the feature priced, so what the client and the rest of the path spend
//! cancels out.
use bytes::{BufMut, BytesMut};
use ferrosa_cql::frame::{
    encode_v5_message_compressed, Compression, CqlCodec, CqlFrame, FrameHeader, Opcode,
};
use ferrosa_cql::test_util::{serve_connection, standalone_for_test_with, StandaloneOptions};
use ferrosa_net::task_pool::TaskPool;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio_util::codec::Encoder;

const OP_STARTUP: u8 = 0x01;
const OP_READY: u8 = 0x02;
const OP_QUERY: u8 = 0x07;
const OP_RESULT: u8 = 0x08;
const OP_PREPARE: u8 = 0x09;
const OP_EXECUTE: u8 = 0x0A;
const CL_ONE: u16 = 0x0001;
const VALUE_LEN: usize = 100;
const WARM_OPS: usize = 256;
const MEASURED_OPS: usize = 512;

/// How the connection frames its messages after STARTUP.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Wire {
    /// Protocol v4: bare 9-byte envelopes.
    V4,
    /// Protocol v5 segments, no compression (three-byte segment header).
    V5Plain,
    /// Protocol v5 segments with LZ4 negotiated (five-byte segment header).
    /// Requests travel uncompressed (uncompressed length 0), as a driver
    /// sends a request that does not shrink.
    V5Lz4,
    /// LZ4 negotiated, and requests compressed whenever that shrinks them.
    V5Lz4CompressedRequests,
}

impl Wire {
    fn lz4(self) -> bool {
        matches!(self, Wire::V5Lz4 | Wire::V5Lz4CompressedRequests)
    }
}

struct Client {
    pipe: DuplexStream,
    wire: Wire,
    /// Encodes v5 requests (segments with CRCs). Unused on v4.
    codec: CqlCodec,
    request: BytesMut,
    body: BytesMut,
    segment: Vec<u8>,
    /// The last response's envelope: 9-byte header then body.
    response: Vec<u8>,
}

impl Client {
    fn version(&self) -> u8 {
        if self.wire == Wire::V4 {
            4
        } else {
            5
        }
    }

    /// Start a request body; [`Self::frame`] wraps it.
    fn begin(&mut self) {
        self.body.clear();
    }

    /// Frame the body built since [`Self::begin`] into `self.request`.
    fn frame(&mut self, opcode: u8, framed: bool) {
        self.request.clear();
        if !framed {
            self.request.put_u8(self.version());
            self.request.put_u8(0);
            self.request.put_i16(1);
            self.request.put_u8(opcode);
            self.request.put_u32(self.body.len() as u32);
            self.request.extend_from_slice(&self.body);
            return;
        }
        if self.wire == Wire::V5Lz4 {
            self.raw_wide_segment(opcode);
            return;
        }
        let frame = CqlFrame {
            header: FrameHeader {
                version: self.version(),
                flags: 0,
                stream_id: 1,
                opcode: Opcode::try_from(opcode).expect("known request opcode"),
                length: self.body.len() as u32,
            },
            body: self.body.clone().freeze(),
        };
        self.codec
            .encode(frame, &mut self.request)
            .expect("encode request");
    }

    /// One self-contained wide (LZ4-connection) segment carrying the envelope
    /// uncompressed: uncompressed length 0.
    fn raw_wide_segment(&mut self, opcode: u8) {
        let header = FrameHeader {
            version: self.version(),
            flags: 0,
            stream_id: 1,
            opcode: Opcode::try_from(opcode).expect("known request opcode"),
            length: self.body.len() as u32,
        };
        encode_v5_message_compressed(&header, &self.body, None, &mut self.request);
    }

    /// Write `self.request` and read one response envelope into
    /// `self.response`. Returns the response opcode.
    async fn round_trip(&mut self, framed: bool) -> u8 {
        self.pipe.write_all(&self.request).await.expect("write");
        if framed {
            self.read_segment().await;
        } else {
            self.read_envelope().await;
        }
        self.response[4]
    }

    async fn read_envelope(&mut self) {
        self.response.resize(9, 0);
        self.pipe
            .read_exact(&mut self.response[..9])
            .await
            .expect("header");
        let len = u32::from_be_bytes(self.response[5..9].try_into().expect("4 bytes")) as usize;
        self.response.resize(9 + len, 0);
        self.pipe
            .read_exact(&mut self.response[9..])
            .await
            .expect("body");
    }

    /// Read one self-contained v5 segment and leave its plaintext envelope in
    /// `self.response`, without allocating once the buffers are warm.
    async fn read_segment(&mut self) {
        let compressed = self.wire.lz4();
        let header_len = if compressed { 5 } else { 3 };
        let mut header = [0u8; 8];
        self.pipe
            .read_exact(&mut header[..header_len + 3])
            .await
            .expect("segment header");
        let mut bits = [0u8; 8];
        bits[..header_len].copy_from_slice(&header[..header_len]);
        let bits = u64::from_le_bytes(bits);
        let payload_len = (bits & 0x1_FFFF) as usize;
        let uncompressed_len = if compressed {
            ((bits >> 17) & 0x1_FFFF) as usize
        } else {
            0
        };
        self.segment.resize(payload_len + 4, 0);
        self.pipe
            .read_exact(&mut self.segment[..])
            .await
            .expect("segment payload");
        if uncompressed_len == 0 {
            self.response.clear();
            self.response
                .extend_from_slice(&self.segment[..payload_len]);
        } else {
            self.response.resize(uncompressed_len, 0);
            let n = lz4_flex::block::decompress_into(
                &self.segment[..payload_len],
                &mut self.response[..],
            )
            .expect("lz4 segment");
            assert_eq!(n, uncompressed_len, "decompressed length");
        }
        let body_len = u32::from_be_bytes(self.response[5..9].try_into().expect("4 bytes"));
        assert_eq!(
            self.response.len(),
            9 + body_len as usize,
            "one envelope per segment"
        );
    }

    async fn startup(&mut self) {
        self.begin();
        let mut options = vec![("CQL_VERSION", "3.0.0")];
        if self.wire.lz4() {
            options.push(("COMPRESSION", "lz4"));
        }
        self.body.put_u16(options.len() as u16);
        for (k, v) in options {
            for s in [k, v] {
                self.body.put_u16(s.len() as u16);
                self.body.extend_from_slice(s.as_bytes());
            }
        }
        self.frame(OP_STARTUP, false);
        let op = self.round_trip(false).await;
        assert_eq!(op, OP_READY, "STARTUP");
        if self.wire != Wire::V4 {
            if self.wire.lz4() {
                self.codec.set_compression(Compression::Lz4);
            }
            self.codec.enable_v5_framing();
        }
    }

    fn framed(&self) -> bool {
        self.wire != Wire::V4
    }

    async fn query(&mut self, cql: &str) -> &[u8] {
        self.begin();
        self.body.put_u32(cql.len() as u32);
        self.body.extend_from_slice(cql.as_bytes());
        self.body.put_u16(CL_ONE);
        if self.wire == Wire::V4 {
            self.body.put_u8(0);
        } else {
            self.body.put_u32(0); // v5 query flags are an [int]
        }
        let framed = self.framed();
        self.frame(OP_QUERY, framed);
        let op = self.round_trip(framed).await;
        assert_eq!(
            op,
            OP_RESULT,
            "{cql}: {:?}",
            String::from_utf8_lossy(&self.response)
        );
        &self.response[9..]
    }

    async fn prepare(&mut self, cql: &str) -> [u8; 16] {
        self.begin();
        self.body.put_u32(cql.len() as u32);
        self.body.extend_from_slice(cql.as_bytes());
        if self.wire != Wire::V4 {
            self.body.put_u32(0); // v5 PREPARE flags
        }
        let framed = self.framed();
        self.frame(OP_PREPARE, framed);
        let op = self.round_trip(framed).await;
        assert_eq!(op, OP_RESULT, "{cql}");
        let body = &self.response[9..];
        assert_eq!(&body[0..6], &[0, 0, 0, 4, 0, 16]);
        body[6..22].try_into().expect("16-byte id")
    }

    /// Build (once) the EXECUTE request for `id` with a bigint key and, for a
    /// write, a blob value. The measured loop resends these bytes, so the
    /// client allocates nothing per request.
    fn build_execute(&mut self, id: &[u8; 16], key: i64, value: Option<&[u8]>) -> BytesMut {
        self.begin();
        self.body.put_u16(16);
        self.body.extend_from_slice(id);
        if self.wire != Wire::V4 {
            self.body.put_u16(0); // v5: empty result_metadata_id
        }
        self.body.put_u16(CL_ONE);
        if self.wire == Wire::V4 {
            self.body.put_u8(0x01); // values
        } else {
            self.body.put_u32(0x01);
        }
        self.body.put_u16(if value.is_some() { 2 } else { 1 });
        self.body.put_i32(8);
        self.body.put_i64(key);
        if let Some(value) = value {
            self.body.put_i32(value.len() as i32);
            self.body.extend_from_slice(value);
        }
        let framed = self.framed();
        self.frame(OP_EXECUTE, framed);
        self.request.clone()
    }

    async fn execute_prebuilt(&mut self, request: &BytesMut) {
        self.request.clear();
        self.request.extend_from_slice(request);
        let framed = self.framed();
        let op = self.round_trip(framed).await;
        assert_eq!(
            op,
            OP_RESULT,
            "{:?}",
            String::from_utf8_lossy(&self.response)
        );
    }
}

/// A node, one connection to it, and the two prepared statements every test
/// drives: a single-row INSERT and a single-partition SELECT.
struct Fixture {
    rt: tokio::runtime::Runtime,
    client: Client,
    insert: BytesMut,
    select: BytesMut,
    state: std::sync::Arc<ferrosa_cql::router::SharedState>,
    _dir: tempfile::TempDir,
}

fn fixture(wire: Wire, active_query_tracking: bool) -> Fixture {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let dir = tempfile::tempdir().expect("tempdir");
    let state = standalone_for_test_with(
        dir.path(),
        StandaloneOptions {
            flush_threshold_bytes: 1 << 30,
            active_query_tracking,
            ..StandaloneOptions::default()
        },
    );
    let (client_side, server_side) = tokio::io::duplex(1 << 16);
    let served = std::sync::Arc::clone(&state);
    let (client, insert, select) = rt.block_on(async move {
        tokio::spawn(serve_connection(
            server_side,
            served,
            TaskPool::current("test-front-end-per-request"),
        ));
        let mut client = Client {
            pipe: client_side,
            wire,
            codec: CqlCodec::new(64 * 1024 * 1024),
            request: BytesMut::with_capacity(4096),
            body: BytesMut::with_capacity(4096),
            segment: Vec::with_capacity(4096),
            response: Vec::with_capacity(4096),
        };
        client.startup().await;
        client
            .query(
                "CREATE KEYSPACE ks WITH replication = \
                 {'class': 'SimpleStrategy', 'replication_factor': 1}",
            )
            .await;
        client
            .query("CREATE TABLE ks.kv (k bigint PRIMARY KEY, v blob)")
            .await;
        let insert_id = client
            .prepare("INSERT INTO ks.kv (k, v) VALUES (?, ?)")
            .await;
        let select_id = client.prepare("SELECT v FROM ks.kv WHERE k = ?").await;
        // A compressible value, so an LZ4 connection really compresses the
        // SELECT response rather than sending it raw.
        let value = [0xABu8; VALUE_LEN];
        let insert = client.build_execute(&insert_id, 7, Some(&value));
        let select = client.build_execute(&select_id, 7, None);
        (client, insert, select)
    });
    Fixture {
        rt,
        client,
        insert,
        select,
        state,
        _dir: dir,
    }
}

impl Fixture {
    fn run(&mut self, write: bool, ops: usize) {
        let request = if write { &self.insert } else { &self.select };
        let client = &mut self.client;
        self.rt.block_on(async {
            for _ in 0..ops {
                client.execute_prebuilt(request).await;
            }
        });
    }

    /// Heap allocations per request over `MEASURED_OPS` requests, after a
    /// warm-up that fills the plan caches and the reusable buffers.
    fn allocations_per_op(&mut self, write: bool) -> f64 {
        self.run(write, WARM_OPS);
        let counted = allocation_counter::measure(|| self.run(write, MEASURED_OPS));
        counted.count_total as f64 / MEASURED_OPS as f64
    }
}

/// `system_observability.active_queries` must not cost a request a heap
/// allocation: a node that tracks in-flight statements allocates exactly as
/// often per prepared EXECUTE as one that does not.
///
/// RED on the DashMap tracker: every statement allocated its label and four
/// owned strings, and the map re-allocated on growth.
#[test]
fn active_query_registration_allocates_nothing_per_execute() {
    for write in [true, false] {
        let on = fixture(Wire::V4, true).allocations_per_op(write);
        let off = fixture(Wire::V4, false).allocations_per_op(write);
        let shape = if write { "INSERT" } else { "SELECT" };
        eprintln!("active_queries {shape}: {on:.2} allocations/op tracked, {off:.2} untracked");
        assert!(
            on - off < 0.5,
            "prepared {shape}: active_queries registration allocated \
             {:.2} times per EXECUTE ({on:.2} tracked vs {off:.2} untracked)",
            on - off
        );
    }
}

/// While a statement runs, `active_queries` shows it: the table read by a
/// SELECT lists that SELECT itself, with the connection's keyspace, client
/// address, role and state. Pins the table's contents across the tracker's
/// storage change.
#[test]
fn active_queries_shows_the_statement_in_flight() {
    let mut fx = fixture(Wire::V4, true);
    fx.state
        .schema
        .virtual_tables()
        .register(std::sync::Arc::new(
            ferrosa_cql::virtual_tables::ActiveQueriesTable::new(fx.state.query_tracker.clone()),
        ));
    let client = &mut fx.client;
    let rows = fx.rt.block_on(async {
        client.query("USE ks").await;
        let body = client
            .query(
                "SELECT query_text, keyspace, client_address, username, state \
                 FROM system_observability.active_queries",
            )
            .await;
        text_rows(body)
    });
    assert_eq!(rows.len(), 1, "one statement in flight: {rows:?}");
    let cell = |name: &str| {
        rows[0]
            .iter()
            .find(|(column, _)| column == name)
            .map(|(_, value)| value.as_str())
            .unwrap_or_else(|| panic!("no column {name} in {rows:?}"))
    };
    // The reading SELECT is the only statement in flight, so it is the row.
    assert_eq!(
        cell("query_text"),
        "SELECT system_observability.active_queries"
    );
    assert_eq!(cell("keyspace"), "ks");
    assert_eq!(cell("client_address"), "127.0.0.1:19042");
    assert_eq!(cell("username"), "cassandra");
    assert_eq!(cell("state"), "executing");
    // Nothing stays registered once it completes.
    assert_eq!(fx.state.query_tracker.active_count(), 0);
}

/// A prepared EXECUTE parses no schema type name: the column types it needs
/// were resolved once, for the prepared statement and schema version.
///
/// RED before: the fast paths parsed each bound column's type string, the
/// partition key's, and every result column's, on every request.
#[test]
fn prepared_execute_parses_no_type_names() {
    let mut fx = fixture(Wire::V4, true);
    for write in [true, false] {
        fx.run(write, WARM_OPS);
        let before = ferrosa_cql::bridge::type_name_parses_on_this_thread();
        fx.run(write, MEASURED_OPS);
        let parses = ferrosa_cql::bridge::type_name_parses_on_this_thread() - before;
        let per_op = parses as f64 / MEASURED_OPS as f64;
        let shape = if write { "INSERT" } else { "SELECT" };
        eprintln!("prepared {shape}: {per_op:.2} type-name parses/op");
        assert_eq!(
            parses, 0,
            "prepared {shape}: parsed {per_op:.2} schema type names per EXECUTE"
        );
    }
}

/// Allocations per response that `lz4_flex` makes itself: `compress_into`
/// builds its 8 KiB match table afresh on every call, and its public API has
/// no way to reuse one.
const LZ4_TABLE_ALLOCATIONS: f64 = 1.0;

/// Encoding a response on an LZ4 v5 connection allocates nothing beyond
/// LZ4's own match table: the segment is compressed straight into the write
/// buffer. Requests travel uncompressed here, so only the response side
/// differs from the uncompressed connection.
///
/// RED before (5.02 extra allocations per SELECT): each response was copied
/// into a fresh envelope, compressed into one vector, copied behind a length
/// prefix into a second, then copied into the write buffer.
#[test]
fn compressed_response_encode_allocates_only_lz4s_table() {
    for write in [false, true] {
        let lz4 = fixture(Wire::V5Lz4, true).allocations_per_op(write);
        let plain = fixture(Wire::V5Plain, true).allocations_per_op(write);
        let shape = if write { "INSERT" } else { "SELECT" };
        eprintln!("v5 {shape}: {lz4:.2} allocations/op with LZ4, {plain:.2} without");
        assert!(
            lz4 - plain < LZ4_TABLE_ALLOCATIONS + 0.5,
            "prepared {shape}: LZ4 response encode allocated {:.2} extra times per \
             response ({lz4:.2} vs {plain:.2}); {LZ4_TABLE_ALLOCATIONS} is LZ4's own table",
            lz4 - plain
        );
    }
}

/// Decoding an LZ4-compressed request allocates no more than reading an
/// uncompressed one: the block is decompressed straight into a body buffer
/// the codec reuses.
///
/// The prepared INSERT carries a compressible 100-byte value, so the client
/// compresses it. Its VOID response is too small to shrink, so the encode
/// side adds only LZ4's table (it tries, then sends the response raw).
///
/// RED before (7.97 extra allocations per INSERT, response side included): the
/// block was copied behind
/// a length prefix into a fresh vector, decompressed into a second, and that
/// vector wrapped in a `Bytes` that allocated again when sliced.
#[test]
fn compressed_request_decode_allocates_like_plain() {
    let lz4 = fixture(Wire::V5Lz4CompressedRequests, true).allocations_per_op(true);
    let plain = fixture(Wire::V5Plain, true).allocations_per_op(true);
    eprintln!(
        "v5 INSERT, compressed requests: {lz4:.2} allocations/op with LZ4, {plain:.2} without"
    );
    assert!(
        lz4 - plain < LZ4_TABLE_ALLOCATIONS + 0.5,
        "prepared INSERT: an LZ4 request cost {:.2} extra allocations ({lz4:.2} vs \
         {plain:.2}); {LZ4_TABLE_ALLOCATIONS} is LZ4's own table, spent on the response",
        lz4 - plain
    );
}

/// Decode a ROWS result of primitive-typed columns into `(name, cells)`
/// per column, each cell as text (bigint cells as their decimal value).
fn text_rows(body: &[u8]) -> Vec<Vec<(String, String)>> {
    let mut at = 0usize;
    let int = |at: &mut usize| {
        let v = i32::from_be_bytes(body[*at..*at + 4].try_into().expect("int"));
        *at += 4;
        v
    };
    let string = |at: &mut usize| {
        let n = u16::from_be_bytes(body[*at..*at + 2].try_into().expect("short")) as usize;
        let s = String::from_utf8(body[*at + 2..*at + 2 + n].to_vec()).expect("utf8");
        *at += 2 + n;
        s
    };
    assert_eq!(int(&mut at), 2, "ROWS result");
    let flags = int(&mut at);
    let column_count = int(&mut at) as usize;
    if flags & 0x0002 != 0 {
        let n = int(&mut at);
        at += n.max(0) as usize; // paging state
    }
    if flags & 0x0001 != 0 {
        string(&mut at);
        string(&mut at);
    }
    let mut columns = Vec::with_capacity(column_count);
    for _ in 0..column_count {
        if flags & 0x0001 == 0 {
            string(&mut at);
            string(&mut at);
        }
        let name = string(&mut at);
        let ty = u16::from_be_bytes(body[at..at + 2].try_into().expect("type"));
        at += 2;
        assert!(ty < 0x20, "primitive column type, got {ty:#06x}");
        columns.push((name, ty));
    }
    let count = int(&mut at) as usize;
    (0..count)
        .map(|_| {
            columns
                .iter()
                .map(|(name, ty)| {
                    let n = int(&mut at);
                    assert!(n >= 0, "null cell in {name}");
                    let cell = &body[at..at + n as usize];
                    at += n as usize;
                    let text = if *ty == 0x0002 {
                        i64::from_be_bytes(cell.try_into().expect("bigint")).to_string()
                    } else {
                        String::from_utf8(cell.to_vec()).expect("utf8")
                    };
                    (name.clone(), text)
                })
                .collect()
        })
        .collect()
}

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

//! Price the CQL request hot path per operation: heap allocations, bytes
//! allocated, and wall time, for a prepared single-row write and read (t_7cba4b23).
//!
//! The whole path runs in memory on one current-thread runtime: frames go over
//! a `tokio::io::duplex` pipe into the real connection loop, which spawns the
//! per-request task exactly as the server does, routes through a standalone
//! node (`WritePath::Direct`), and writes the response back. Allocation counts
//! come from `allocation_counter` (it replaces the global allocator in this
//! binary and counts the calling thread), so they include the client side of
//! the pipe, which is written to reuse its buffers. Not production jemalloc.
//!
//! The `cql_v5_lz4_codec` group prices the codec alone on an LZ4 v5
//! connection: encoding one compressible response segment, and decoding one
//! compressed request segment (t_8cac6a73).
//!
//! Last revised: 2026-12-14
//! Correctness: the measured loop only times successful RESULT responses.
use std::hint::black_box;
use std::time::{Duration, Instant};

use bytes::{BufMut, BytesMut};
use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use ferrosa_cql::frame::{Compression, CqlCodec, CqlFrame, FrameHeader, Opcode};
use ferrosa_cql::test_util::{serve_connection, standalone_for_test_with_flush_threshold};
use ferrosa_net::task_pool::TaskPool;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio_util::codec::{Decoder, Encoder};

const OP_STARTUP: u8 = 0x01;
const OP_QUERY: u8 = 0x07;
const OP_RESULT: u8 = 0x08;
const OP_PREPARE: u8 = 0x09;
const OP_EXECUTE: u8 = 0x0A;
const CL_ONE: u16 = 0x0001;
const VALUE_BYTES: usize = 100;
const MEASURED_OPS: u64 = 2_000;

struct Client {
    pipe: DuplexStream,
    request: BytesMut,
    response: Vec<u8>,
}

impl Client {
    fn begin(&mut self, opcode: u8) {
        self.request.clear();
        self.request.put_u8(4);
        self.request.put_u8(0);
        self.request.put_i16(1);
        self.request.put_u8(opcode);
        self.request.put_u32(0);
    }

    /// Send the frame built since `begin` and read its response into
    /// `self.response`. Returns the response opcode.
    async fn round_trip(&mut self) -> u8 {
        let body_len = (self.request.len() - 9) as u32;
        self.request[5..9].copy_from_slice(&body_len.to_be_bytes());
        self.pipe.write_all(&self.request).await.expect("write");
        let mut header = [0u8; 9];
        self.pipe.read_exact(&mut header).await.expect("header");
        let len = u32::from_be_bytes(header[5..9].try_into().expect("4 bytes")) as usize;
        self.response.resize(len, 0);
        self.pipe
            .read_exact(&mut self.response[..len])
            .await
            .expect("body");
        header[4]
    }

    async fn query(&mut self, cql: &str) {
        self.begin(OP_QUERY);
        self.request.put_u32(cql.len() as u32);
        self.request.extend_from_slice(cql.as_bytes());
        self.request.put_u16(CL_ONE);
        self.request.put_u8(0);
        let op = self.round_trip().await;
        assert_eq!(
            op,
            OP_RESULT,
            "{cql}: {:?}",
            String::from_utf8_lossy(&self.response)
        );
    }

    async fn prepare(&mut self, cql: &str) -> [u8; 16] {
        self.begin(OP_PREPARE);
        self.request.put_u32(cql.len() as u32);
        self.request.extend_from_slice(cql.as_bytes());
        let op = self.round_trip().await;
        assert_eq!(op, OP_RESULT, "{cql}");
        // [int kind=4][short 16][16 bytes id]...
        assert_eq!(&self.response[0..6], &[0, 0, 0, 4, 0, 16]);
        self.response[6..22].try_into().expect("16-byte id")
    }

    /// EXECUTE `id` with a bigint key and, for writes, a blob value.
    async fn execute(&mut self, id: &[u8; 16], key: i64, value: Option<&[u8]>) {
        self.begin(OP_EXECUTE);
        self.request.put_u16(16);
        self.request.extend_from_slice(id);
        self.request.put_u16(CL_ONE);
        self.request.put_u8(0x01); // values
        self.request.put_u16(if value.is_some() { 2 } else { 1 });
        self.request.put_i32(8);
        self.request.put_i64(key);
        if let Some(value) = value {
            self.request.put_i32(value.len() as i32);
            self.request.extend_from_slice(value);
        }
        let op = self.round_trip().await;
        assert_eq!(
            op,
            OP_RESULT,
            "{:?}",
            String::from_utf8_lossy(&self.response)
        );
    }
}

struct Fixture {
    rt: tokio::runtime::Runtime,
    client: Client,
    insert: [u8; 16],
    select: [u8; 16],
    _dir: tempfile::TempDir,
}

fn fixture() -> Fixture {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let dir = tempfile::tempdir().expect("tempdir");
    // A large flush threshold keeps the rows in the memtable: this prices the
    // request path, not SSTable flushes.
    let state = standalone_for_test_with_flush_threshold(dir.path(), 1 << 30);
    let (client_side, server_side) = tokio::io::duplex(1 << 16);
    let (insert, select, client) = rt.block_on(async {
        tokio::spawn(serve_connection(
            server_side,
            state,
            TaskPool::current("bench-cql-request"),
        ));
        let mut client = Client {
            pipe: client_side,
            request: BytesMut::with_capacity(4096),
            response: Vec::with_capacity(4096),
        };
        client.begin(OP_STARTUP);
        client.request.put_u16(1);
        for s in ["CQL_VERSION", "3.0.0"] {
            client.request.put_u16(s.len() as u16);
            client.request.extend_from_slice(s.as_bytes());
        }
        client.round_trip().await;
        client
            .query(
                "CREATE KEYSPACE bench WITH replication = \
                 {'class': 'SimpleStrategy', 'replication_factor': 1}",
            )
            .await;
        client
            .query("CREATE TABLE bench.kv (k bigint PRIMARY KEY, v blob)")
            .await;
        let insert = client
            .prepare("INSERT INTO bench.kv (k, v) VALUES (?, ?)")
            .await;
        let select = client.prepare("SELECT v FROM bench.kv WHERE k = ?").await;
        (insert, select, client)
    });
    Fixture {
        rt,
        client,
        insert,
        select,
        _dir: dir,
    }
}

/// Run `ops` writes (or reads) starting at key `first`.
fn run(fx: &mut Fixture, write: bool, first: i64, ops: u64) {
    let value = [0xABu8; VALUE_BYTES];
    let (insert, select) = (fx.insert, fx.select);
    let client = &mut fx.client;
    fx.rt.block_on(async {
        for i in 0..ops as i64 {
            let key = (first + i) % 100_000;
            if write {
                client.execute(&insert, key, Some(&value)).await;
            } else {
                client.execute(&select, key, None).await;
            }
        }
    });
}

/// Count client polls separately. A guard spanning an await would also charge
/// server tasks on the current-thread runtime to the client.
fn measured_write(fx: &mut Fixture, first: i64) -> u64 {
    use std::future::{poll_fn, Future};
    let mut client_calls = 0;
    let started = Instant::now();
    let total = allocation_counter::measure(|| {
        fx.rt.block_on(async {
            let mut client = std::pin::pin!(async {
                for i in 0..MEASURED_OPS {
                    fx.client
                        .execute(&fx.insert, first + i as i64, Some(&[0xAB; VALUE_BYTES]))
                        .await;
                    assert_eq!(fx.client.response, [0, 0, 0, 1], "expected RESULT VOID");
                }
            });
            poll_fn(|cx| {
                let mut result = std::task::Poll::Pending;
                client_calls +=
                    allocation_counter::measure(|| result = client.as_mut().poll(cx)).count_total;
                result
            })
            .await
        });
    });
    let ops = MEASURED_OPS as f64;
    let server = total.count_total - client_calls;
    eprintln!(
        "write first={first} client={:.3} nonclient={:.3} total_bytes={:.1} us={:.2} target=2",
        client_calls as f64 / ops,
        server as f64 / ops,
        total.bytes_total as f64 / ops,
        started.elapsed().as_secs_f64() * 1e6 / ops
    );
    server
}

fn report_allocations(fx: &mut Fixture) {
    // Warm both paths (prepared-plan caches, memtable shards, channel blocks).
    run(fx, true, 0, 2_000);
    run(fx, false, 0, 2_000);
    let overwrite = measured_write(fx, 0);
    let insert = measured_write(fx, 10_000);
    assert!(
        overwrite <= 8 * MEASURED_OPS && insert <= 12 * MEASURED_OPS,
        "prepared write allocation regression"
    );
    for (name, write) in [("write", true), ("read", false)] {
        let started = Instant::now();
        let counted = allocation_counter::measure(|| run(fx, write, 0, MEASURED_OPS));
        let elapsed = started.elapsed();
        let ops = MEASURED_OPS as f64;
        eprintln!(
            "request_path_alloc {name}: {:.2} allocations/op, {:.0} bytes/op, \
             peak live {} bytes, {:.2} us/op (counting allocator)",
            counted.count_total as f64 / ops,
            counted.bytes_total as f64 / ops,
            counted.bytes_max,
            elapsed.as_secs_f64() * 1e6 / ops,
        );
        assert!(counted.count_total > 0, "the counter saw no allocation");
    }
}

fn benchmarks(c: &mut Criterion) {
    let mut fx = fixture();
    report_allocations(&mut fx);
    let mut group = c.benchmark_group("cql_request_path");
    group.throughput(Throughput::Elements(1));
    let mut next = 0i64;
    group.bench_function("prepared_write", |b| {
        b.iter_custom(|iters| {
            let started = Instant::now();
            run(&mut fx, true, next, iters);
            next = next.wrapping_add(iters as i64);
            black_box(started.elapsed())
        })
    });
    group.bench_function("prepared_read", |b| {
        b.iter_custom(|iters| {
            let started = Instant::now();
            run(&mut fx, false, 0, iters);
            black_box(started.elapsed())
        })
    });
    group.finish();
    lz4_codec_benchmarks(c);
}

/// A v5 codec with LZ4 negotiated, as the server holds one per connection.
fn lz4_codec() -> CqlCodec {
    let mut codec = CqlCodec::new(1 << 26);
    codec.set_compression(Compression::Lz4);
    codec.enable_v5_framing();
    codec
}

/// A frame whose body LZ4 shrinks: a 40-byte header-like prefix and a
/// repeated 100-byte value, the shape of a one-row ROWS response.
fn compressible_frame(opcode: Opcode) -> CqlFrame {
    let mut body = vec![0u8; 40];
    body.extend_from_slice(&[0xAB; VALUE_BYTES]);
    CqlFrame {
        header: FrameHeader {
            version: 5,
            flags: 0,
            stream_id: 1,
            opcode,
            length: body.len() as u32,
        },
        body: body.into(),
    }
}

fn lz4_codec_benchmarks(c: &mut Criterion) {
    let mut group = c.benchmark_group("cql_v5_lz4_codec");
    group.throughput(Throughput::Elements(1));
    let mut encoder = lz4_codec();
    let response = compressible_frame(Opcode::Result);
    let mut dst = BytesMut::with_capacity(1 << 16);
    group.bench_function("encode_response", |b| {
        b.iter(|| {
            dst.clear();
            encoder
                .encode(black_box(response.clone()), &mut dst)
                .expect("encode response");
            black_box(dst.len())
        })
    });
    let mut wire = BytesMut::new();
    lz4_codec()
        .encode(compressible_frame(Opcode::Execute), &mut wire)
        .expect("encode request");
    let mut decoder = lz4_codec();
    let mut src = BytesMut::with_capacity(1 << 16);
    group.bench_function("decode_request", |b| {
        b.iter(|| {
            src.extend_from_slice(&wire);
            let frame = decoder
                .decode(&mut src)
                .expect("decode request")
                .expect("a whole request");
            black_box(frame.body.len())
        })
    });
    group.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default().sample_size(30)
        .warm_up_time(Duration::from_secs(1)).measurement_time(Duration::from_secs(4));
    targets = benchmarks
}
criterion_main!(benches);

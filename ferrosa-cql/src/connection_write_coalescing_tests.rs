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

//! Module: Count the socket writes one CQL connection makes for its responses.
//! Correctness: Responses ready together share a write; a lone response is not delayed; bytes, order, errors and backpressure are unchanged.
//! Last revised: 2026-12-11
//! Last changed: Count writes for pipelined responses when the loop and its handlers share one worker.

use std::pin::Pin;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::{BufMut, BytesMut};
use ferrosa_net::task_pool::TaskPool;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf};

use super::tests::setup_state;
use crate::connection::{MAX_COALESCED_RESPONSES, MAX_COALESCED_RESPONSE_BYTES};

const WRITES_FAIL: u8 = 1;
const WRITES_STALL: u8 = 2;

#[derive(Default)]
struct Shared {
    writes: AtomicUsize,
    written: Mutex<Vec<u8>>,
    mode: AtomicU8,
}

/// The test's view of the server's socket: one `poll_write` that accepts
/// bytes is one socket write.
#[derive(Clone)]
struct WriteProbe(Arc<Shared>);

impl WriteProbe {
    fn writes(&self) -> usize {
        self.0.writes.load(Ordering::SeqCst)
    }
    fn bytes(&self) -> Vec<u8> {
        self.0.written.lock().unwrap().clone()
    }
    fn fail_writes(&self) {
        self.0.mode.store(WRITES_FAIL, Ordering::SeqCst);
    }
    fn stall_writes(&self) {
        self.0.mode.store(WRITES_STALL, Ordering::SeqCst);
    }
}

struct CountingStream {
    inner: DuplexStream,
    shared: Arc<Shared>,
}

impl AsyncRead for CountingStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for CountingStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.shared.mode.load(Ordering::SeqCst) {
            WRITES_FAIL => {
                return Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "test stream: writes fail",
                )))
            }
            // A client that stopped reading. Nothing wakes this write; the
            // connection loop is stuck in it, which is what the test checks.
            WRITES_STALL => return Poll::Pending,
            _ => {}
        }
        let poll = Pin::new(&mut self.inner).poll_write(cx, buf);
        if let Poll::Ready(Ok(n)) = &poll {
            self.shared.writes.fetch_add(1, Ordering::SeqCst);
            self.shared
                .written
                .lock()
                .unwrap()
                .extend_from_slice(&buf[..*n]);
        }
        poll
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

fn string(body: &mut BytesMut, value: &str) {
    body.put_u16(value.len() as u16);
    body.extend_from_slice(value.as_bytes());
}

fn frame(opcode: u8, stream: i16, body: &[u8]) -> BytesMut {
    let mut bytes = BytesMut::with_capacity(9 + body.len());
    bytes.put_u8(4);
    bytes.put_u8(0);
    bytes.put_i16(stream);
    bytes.put_u8(opcode);
    bytes.put_u32(body.len() as u32);
    bytes.extend_from_slice(body);
    bytes
}

const OP_STARTUP: u8 = 0x01;
const OP_READY: u8 = 0x02;
const OP_RESULT: u8 = 0x08;
const OP_PREPARE: u8 = 0x09;

/// PREPARE is dispatched to the request pool like EXECUTE, and its response
/// depends only on the statement, so two runs produce the same bytes.
fn prepare(stream: i16) -> BytesMut {
    let query = "SELECT cluster_name FROM system.local";
    let mut body = BytesMut::new();
    body.put_u32(query.len() as u32);
    body.extend_from_slice(query.as_bytes());
    frame(OP_PREPARE, stream, &body)
}

async fn response(client: &mut DuplexStream) -> (i16, u8, Vec<u8>) {
    let mut header = [0; 9];
    client.read_exact(&mut header).await.unwrap();
    let stream = i16::from_be_bytes([header[2], header[3]]);
    let length = u32::from_be_bytes(header[5..9].try_into().unwrap()) as usize;
    assert!(length <= 65536, "test response must remain bounded");
    let mut body = vec![0; length];
    client.read_exact(&mut body).await.unwrap();
    (stream, header[4], body)
}

async fn response_within(client: &mut DuplexStream, what: &str) -> (i16, u8, Vec<u8>) {
    tokio::time::timeout(Duration::from_secs(10), response(client))
        .await
        .unwrap_or_else(|_| panic!("{what}"))
}

/// Holds the request pool's only worker until released, so requests queue
/// behind it and then all finish before the connection loop runs again.
struct WorkerGate(Option<std::sync::mpsc::SyncSender<()>>);
impl WorkerGate {
    fn release(&mut self) {
        if let Some(sender) = self.0.take() {
            // The worker may already be gone on a failing test; the gate is
            // only a signal, so a closed channel needs no handling.
            if sender.try_send(()).is_err() {
                eprintln!("worker gate: the held worker already exited");
            }
        }
    }
}
impl Drop for WorkerGate {
    fn drop(&mut self) {
        self.release();
    }
}

struct Wire {
    client: DuplexStream,
    probe: WriteProbe,
    connection: tokio::task::JoinHandle<()>,
    state: Arc<crate::router::SharedState>,
    _dir: tempfile::TempDir,
}

/// Open a connection whose requests run on `workers`, complete STARTUP, and
/// return it with the write count and bytes still including that handshake.
async fn ready_connection(
    workers: &Arc<tokio::runtime::Runtime>,
    max_in_flight: usize,
    client_buffer: usize,
) -> Wire {
    let (state, dir) = setup_state();
    let (mut client, server) = tokio::io::duplex(client_buffer);
    let shared = Arc::new(Shared::default());
    let probe = WriteProbe(shared.clone());
    let connection = tokio::spawn(crate::connection::handle_connection(
        CountingStream {
            inner: server,
            shared,
        },
        "127.0.0.1:19043".parse().unwrap(),
        65536,
        max_in_flight,
        true,
        state.clone(),
        None,
        TaskPool::runtime("cql-write-coalescing-test", workers.clone()),
    ));
    let mut startup = BytesMut::new();
    startup.put_u16(1);
    string(&mut startup, "CQL_VERSION");
    string(&mut startup, "3.0.0");
    client
        .write_all(&frame(OP_STARTUP, 0, &startup))
        .await
        .unwrap();
    let ready = response_within(&mut client, "no READY").await;
    assert_eq!(ready.1, OP_READY);
    Wire {
        client,
        probe,
        connection,
        state,
        _dir: dir,
    }
}

fn one_worker() -> Arc<tokio::runtime::Runtime> {
    Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap(),
    )
}

fn test_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

struct Observed {
    /// Socket writes made for the responses (the handshake is excluded).
    writes: usize,
    /// Bytes written for the responses.
    bytes: Vec<u8>,
    streams: Vec<i16>,
}

/// Send `count` PREPAREs so that every response is queued for the
/// connection loop before it runs again, then read them all.
fn responses_ready_together(count: i16) -> Observed {
    let workers = one_worker();
    test_runtime().block_on(async {
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
        let mut gate = WorkerGate(Some(release_tx));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (queued_tx, queued_rx) = std::sync::mpsc::channel();
        workers.spawn(async move {
            crate::connection::RESPONSE_QUEUED.with(|probe| probe.set(queued_tx).unwrap());
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        started_rx.await.unwrap();

        let mut wire = ready_connection(&workers, count as usize, 1 << 20).await;
        let writes_before = wire.probe.writes();
        let bytes_before = wire.probe.bytes().len();

        let mut pipeline = BytesMut::new();
        for stream in 1..=count {
            pipeline.extend_from_slice(&prepare(stream));
        }
        wire.client.write_all(&pipeline).await.unwrap();

        // Every request is dispatched to the pool: the held task plus one
        // task per request are alive.
        tokio::time::timeout(Duration::from_secs(10), async {
            while workers.metrics().num_alive_tasks() != count as usize + 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("every request must be dispatched while the worker is held");

        gate.release();
        // Freeze the connection loop until every response is actually queued.
        // A worker remains alive between requests, so task exit is only a
        // disconnect check. This dedicated pool has exactly one OS thread.
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut queued = Vec::new();
        for _ in 0..count {
            queued.push(
                queued_rx
                    .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                    .expect("request did not queue a response"),
            );
        }
        queued.sort_unstable();
        assert_eq!(queued, (1..=count).collect::<Vec<_>>());

        let mut streams = Vec::new();
        for _ in 0..count {
            let reply = response_within(&mut wire.client, "a queued response was lost").await;
            assert_eq!(reply.1, OP_RESULT, "stream {} got {reply:?}", reply.0);
            streams.push(reply.0);
        }
        let observed = Observed {
            writes: wire.probe.writes() - writes_before,
            bytes: wire.probe.bytes()[bytes_before..].to_vec(),
            streams,
        };
        drop(wire.client);
        tokio::time::timeout(Duration::from_secs(10), wire.connection)
            .await
            .expect("connection must close after its client")
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            while workers.metrics().num_alive_tasks() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("idle workers must exit after disconnect");
        observed
    })
}

/// Send `count` PREPAREs one at a time, reading each response before the
/// next request: no response is ever ready with another.
fn responses_one_at_a_time(count: i16) -> Observed {
    let workers = one_worker();
    test_runtime().block_on(async {
        let mut wire = ready_connection(&workers, count as usize, 1 << 20).await;
        let writes_before = wire.probe.writes();
        let bytes_before = wire.probe.bytes().len();
        let mut streams = Vec::new();
        for stream in 1..=count {
            wire.client.write_all(&prepare(stream)).await.unwrap();
            let reply = response_within(
                &mut wire.client,
                "a lone response must be written without waiting for another",
            )
            .await;
            assert_eq!(reply.1, OP_RESULT);
            streams.push(reply.0);
            assert_eq!(
                wire.probe.writes() - writes_before,
                stream as usize,
                "a lone response takes exactly one socket write"
            );
        }
        Observed {
            writes: wire.probe.writes() - writes_before,
            bytes: wire.probe.bytes()[bytes_before..].to_vec(),
            streams,
        }
    })
}

/// Production layout: the connection loop and its request handlers run on
/// the same worker (`TaskPool::runtime("cql", runtimes.cql)`). Send `count`
/// pipelined PREPAREs in one client write and let the runtime schedule
/// freely; nothing holds a worker. A handler that finishes wakes the loop
/// into the worker's LIFO slot, so the loop runs before the handlers still
/// queued behind it.
fn pipelined_on_one_shared_worker(count: i16) -> Observed {
    let workers = one_worker();
    let pool = workers.clone();
    workers.block_on(async move {
        let task = pool.clone().spawn(async move {
            let mut wire = ready_connection(&pool, count as usize, 1 << 20).await;
            let writes_before = wire.probe.writes();
            let bytes_before = wire.probe.bytes().len();
            let mut pipeline = BytesMut::new();
            for stream in 1..=count {
                pipeline.extend_from_slice(&prepare(stream));
            }
            wire.client.write_all(&pipeline).await.unwrap();
            let mut streams = Vec::new();
            for _ in 0..count {
                let reply =
                    response_within(&mut wire.client, "a pipelined response was lost").await;
                assert_eq!(reply.1, OP_RESULT, "stream {} got {reply:?}", reply.0);
                streams.push(reply.0);
            }
            let observed = Observed {
                writes: wire.probe.writes() - writes_before,
                bytes: wire.probe.bytes()[bytes_before..].to_vec(),
                streams,
            };
            drop(wire.client);
            tokio::time::timeout(Duration::from_secs(10), wire.connection)
                .await
                .expect("connection must close after its client")
                .unwrap();
            observed
        });
        task.await.unwrap()
    })
}

#[test]
fn pipelined_responses_on_the_loops_own_worker_share_one_socket_write() {
    let count = 16;
    let observed = pipelined_on_one_shared_worker(count);
    let mut streams = observed.streams.clone();
    streams.sort_unstable();
    assert_eq!(streams, (1..=count).collect::<Vec<i16>>(), "none lost");
    eprintln!(
        "{count} pipelined responses on a shared worker took {} socket writes ({:.2} responses/write)",
        observed.writes,
        f64::from(count) / observed.writes as f64
    );
    assert!(
        observed.writes <= 2,
        "{count} pipelined responses took {} socket writes; responses whose \
         handlers were already queued on the loop's worker must share a write",
        observed.writes
    );
}

/// A request alone on its connection is answered by its own write, without
/// stepping aside, on the same shared-worker layout.
#[test]
fn lone_request_on_the_loops_own_worker_is_written_at_once() {
    let workers = one_worker();
    let pool = workers.clone();
    workers.block_on(async move {
        pool.clone()
            .spawn(async move {
                let mut wire = ready_connection(&pool, 8, 1 << 20).await;
                let writes_before = wire.probe.writes();
                for stream in 1..=4i16 {
                    wire.client.write_all(&prepare(stream)).await.unwrap();
                    let reply = tokio::time::timeout(
                        Duration::from_millis(500),
                        response(&mut wire.client),
                    )
                    .await
                    .expect("a lone response must be written without waiting for another");
                    assert_eq!((reply.0, reply.1), (stream, OP_RESULT));
                    assert_eq!(
                        wire.probe.writes() - writes_before,
                        stream as usize,
                        "a lone response takes exactly one socket write"
                    );
                }
            })
            .await
            .unwrap();
    });
}

#[test]
fn responses_ready_together_share_one_socket_write_with_unbatched_bytes() {
    let unbatched = responses_one_at_a_time(10);
    assert_eq!(unbatched.writes, 10);
    assert_eq!(unbatched.streams, (1..=10).collect::<Vec<i16>>());

    let batched = responses_ready_together(10);
    assert_eq!(
        batched.streams, unbatched.streams,
        "responses keep the order they were queued in"
    );
    assert_eq!(
        batched.bytes, unbatched.bytes,
        "the wire must carry exactly the bytes of ten separate sends"
    );
    assert_eq!(
        batched.writes, 1,
        "ten ready responses must share one socket write"
    );
}

#[test]
fn response_batch_bound_takes_a_second_write_and_loses_nothing() {
    let count = i16::try_from(MAX_COALESCED_RESPONSES).unwrap() + 8;
    let batched = responses_ready_together(count);
    let mut streams = batched.streams.clone();
    streams.sort_unstable();
    assert_eq!(streams, (1..=count).collect::<Vec<i16>>(), "none lost");
    assert!(
        batched.bytes.len() < MAX_COALESCED_RESPONSE_BYTES,
        "this test is about the count bound; {} bytes would also trip the byte bound",
        batched.bytes.len()
    );
    assert_eq!(
        batched.writes, 2,
        "{count} ready responses are one full batch and one short one"
    );
}

#[test]
fn response_write_error_closes_the_connection() {
    let workers = one_worker();
    test_runtime().block_on(async {
        let mut wire = ready_connection(&workers, 8, 1 << 20).await;
        wire.probe.fail_writes();
        let mut pipeline = BytesMut::new();
        for stream in 1..=3 {
            pipeline.extend_from_slice(&prepare(stream));
        }
        wire.client.write_all(&pipeline).await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), wire.connection)
            .await
            .expect("a failed response write must close the connection")
            .unwrap();
        assert_eq!(wire.state.connection_tracker.active_count(), 0);
        // The client sees the close, not a hang and not a partial response.
        let mut rest = Vec::new();
        let read =
            tokio::time::timeout(Duration::from_secs(10), wire.client.read_to_end(&mut rest))
                .await
                .expect("the client must see the connection close")
                .unwrap();
        assert_eq!(read, 0, "no response bytes were written");
    });
}

/// A client that stops reading must stop the server from accepting more
/// requests: the loop is stuck in the write, so it reads nothing, and the
/// client's own writes back up.
#[test]
fn stalled_client_stops_the_reader() {
    let workers = one_worker();
    test_runtime().block_on(async {
        // A small pipe from client to server: unread requests fill it.
        let mut wire = ready_connection(&workers, 4, 2048).await;
        wire.probe.stall_writes();
        let mut pipeline = BytesMut::new();
        for stream in 1..=512 {
            pipeline.extend_from_slice(&prepare(stream));
        }
        assert!(pipeline.len() > 8 * 2048);
        let blocked =
            tokio::time::timeout(Duration::from_millis(500), wire.client.write_all(&pipeline))
                .await;
        assert!(
            blocked.is_err(),
            "the server kept reading requests while its responses could not be written"
        );
        assert_eq!(wire.probe.writes(), 1, "only the READY was ever written");
        assert!(!wire.connection.is_finished());
        wire.connection.abort();
    });
}

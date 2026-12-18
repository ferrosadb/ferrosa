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

//! Module: Count the socket reads a CQL connection makes per inbound frame, and check that read buffering changes nothing that is decoded.
//! Correctness: Reads are counted at `connection::handle_connection` over a real loopback socket; decoding at any split of the bytes equals decoding the whole stream at once.
//! Last revised: 2026-12-10
//! Last changed: Add read-count, differential, limit, EOF, latency and memory-bound tests for the read buffering.
//!
//! The invariants, one test or more each:
//!
//! 1. Same frames: `every_split_decodes_the_same_frames`,
//!    `one_byte_at_a_time_decodes_the_same_frames`,
//!    `frames_larger_than_a_chunk_decode_the_same_frames` and the property
//!    `any_stream_at_any_split_decodes_the_same_frames`, over v4 envelopes
//!    (plain, LZ4, Snappy) and v5 segments (plain, LZ4).
//! 2. Same limits and errors, and nothing decoded after a bad frame:
//!    `an_oversized_v4_frame_fails_the_same_way_and_ends_the_stream`,
//!    `a_corrupt_v5_segment_fails_the_same_way_and_ends_the_stream`,
//!    `an_unsupported_version_fails_the_same_way_and_ends_the_stream`.
//! 3. Bounded memory: `read_buffer_stays_within_its_bound` and the property.
//! 4. No added latency: `a_buffered_frame_is_returned_without_another_read`.
//! 5. Backpressure: `a_paused_connection_reads_nothing_and_admits_nothing`,
//!    with the `connection_backpressure_*` tests.
//! 6. End of stream inside a frame: `eof_inside_a_frame_ends_the_stream_as_before`.
//!    TLS is covered by `server::tests::server_accepts_tls_connection`, which
//!    runs this decoder over a rustls stream.

// test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
#![allow(clippy::result_large_err)]

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use ferrosa_net::task_pool::TaskPool;
use futures::{FutureExt, SinkExt, StreamExt};
use proptest::prelude::*;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::{Decoder, Encoder, Framed, FramedRead};

use crate::error::CqlError;
use crate::frame::{
    Compression, CqlCodec, CqlFrame, FrameHeader, Opcode, DEFAULT_MAX_FRAME_SIZE, HEADER_SIZE,
    V5_MAX_PAYLOAD,
};
use crate::read_room::{MIN_READ_ROOM, READ_CHUNK};

const WAIT: Duration = Duration::from_secs(10);

// ---------------------------------------------------------------------------
// Read counts at the production entry point
// ---------------------------------------------------------------------------

#[derive(Default)]
struct Counts {
    data_reads: AtomicUsize,
    full_reads: AtomicUsize,
    polls: AtomicUsize,
    smallest_room: AtomicUsize,
}

#[derive(Clone)]
struct ReadProbe(Arc<Counts>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ReadCounts {
    /// `poll_read` calls that returned bytes. On a socket each is one
    /// `recv` system call.
    data: usize,
    /// Of those, the reads that filled all the room they were given. The
    /// runtime cannot tell that such a read emptied the socket, so the next
    /// poll makes one more `recv`. When more bytes were waiting that is a
    /// useful read; when the frame arrived alone it returns `EAGAIN`.
    full: usize,
}

impl ReadProbe {
    fn counts(&self) -> ReadCounts {
        ReadCounts {
            data: self.0.data_reads.load(Ordering::SeqCst),
            full: self.0.full_reads.load(Ordering::SeqCst),
        }
    }

    /// Every `poll_read` call, whatever it returned.
    fn polls(&self) -> usize {
        self.0.polls.load(Ordering::SeqCst)
    }

    fn smallest_room(&self) -> usize {
        self.0.smallest_room.load(Ordering::SeqCst)
    }

    fn forget_smallest_room(&self) {
        self.0.smallest_room.store(usize::MAX, Ordering::SeqCst);
    }
}

impl ReadCounts {
    fn since(self, earlier: ReadCounts) -> ReadCounts {
        ReadCounts {
            data: self.data - earlier.data,
            full: self.full - earlier.full,
        }
    }
}

/// A byte stream that counts the reads made on it and changes nothing.
struct CountingReader<S> {
    inner: S,
    counts: Arc<Counts>,
}

impl<S> CountingReader<S> {
    fn new(inner: S) -> (Self, ReadProbe) {
        let counts = Arc::new(Counts {
            smallest_room: AtomicUsize::new(usize::MAX),
            ..Counts::default()
        });
        (
            Self {
                inner,
                counts: counts.clone(),
            },
            ReadProbe(counts),
        )
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for CountingReader<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let room = buf.remaining();
        let before = buf.filled().len();
        self.counts.polls.fetch_add(1, Ordering::SeqCst);
        let poll = Pin::new(&mut self.inner).poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = &poll {
            let n = buf.filled().len() - before;
            if n > 0 {
                self.counts.data_reads.fetch_add(1, Ordering::SeqCst);
                self.counts.smallest_room.fetch_min(room, Ordering::SeqCst);
                if n == room {
                    self.counts.full_reads.fetch_add(1, Ordering::SeqCst);
                }
            }
        }
        poll
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for CountingReader<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// Run `test` on a current-thread runtime with a separate worker runtime
/// for request handlers, both dropped outside any async context.
fn run<F, Fut>(test: F)
where
    F: FnOnce(TaskPool) -> Fut,
    Fut: Future<Output = ()>,
{
    let workers = Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap(),
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(test(TaskPool::runtime(
        "cql-read-buffering-test",
        workers.clone(),
    )));
}

fn envelope(version: u8, stream_id: i16, opcode: Opcode, body: &[u8]) -> CqlFrame {
    CqlFrame {
        header: FrameHeader {
            version,
            flags: 0,
            stream_id,
            opcode,
            length: body.len() as u32,
        },
        body: Bytes::copy_from_slice(body),
    }
}

fn string(body: &mut BytesMut, value: &str) {
    body.put_u16(value.len() as u16);
    body.extend_from_slice(value.as_bytes());
}

/// A QUERY of about `size` bytes: a real statement padded with spaces, so
/// the server must receive the whole body to answer it.
fn query(version: u8, stream_id: i16, size: usize) -> CqlFrame {
    let mut cql = String::from("SELECT cluster_name FROM system.local");
    while cql.len() < size {
        cql.push(' ');
    }
    let mut body = BytesMut::new();
    body.put_u32(cql.len() as u32);
    body.extend_from_slice(cql.as_bytes());
    body.put_u16(0x0001); // consistency ONE
    if version >= 0x05 {
        body.put_u32(0); // v5 flags are an int
    } else {
        body.put_u8(0);
    }
    envelope(version, stream_id, Opcode::Query, &body)
}

struct Connection {
    client: Framed<TcpStream, CqlCodec>,
    probe: ReadProbe,
    version: u8,
    _dir: tempfile::TempDir,
}

/// The production connection handler on one end of a loopback socket,
/// counted; the test holds the other end, past STARTUP.
async fn counted_connection(version: u8, max_in_flight: usize, task_pool: TaskPool) -> Connection {
    let dir = tempfile::TempDir::new().unwrap();
    let state = crate::test_util::standalone_for_test(dir.path());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (dialed, accepted) = tokio::join!(TcpStream::connect(addr), listener.accept());
    let dialed = dialed.unwrap();
    let (accepted, peer) = accepted.unwrap();
    dialed.set_nodelay(true).unwrap();
    accepted.set_nodelay(true).unwrap();
    let (accepted, probe) = CountingReader::new(accepted);
    tokio::spawn(crate::connection::handle_connection(
        accepted,
        peer,
        DEFAULT_MAX_FRAME_SIZE,
        max_in_flight,
        true,
        state,
        None,
        task_pool,
    ));

    let mut client = Framed::new(dialed, CqlCodec::new(DEFAULT_MAX_FRAME_SIZE));
    let mut startup = BytesMut::new();
    startup.put_u16(1);
    string(&mut startup, "CQL_VERSION");
    string(&mut startup, "3.0.0");
    client
        .send(envelope(version, 0, Opcode::Startup, &startup))
        .await
        .unwrap();
    let ready = tokio::time::timeout(WAIT, client.next())
        .await
        .expect("STARTUP must be answered")
        .unwrap()
        .unwrap();
    assert_eq!(ready.header.opcode, Opcode::Ready);
    if version >= 0x05 {
        client.codec_mut().enable_v5_framing();
    }
    Connection {
        client,
        probe,
        version,
        _dir: dir,
    }
}

impl Connection {
    /// Read one RESULT per stream id.
    async fn expect_results(&mut self, stream_ids: std::ops::RangeInclusive<i16>) {
        let mut seen = std::collections::BTreeSet::new();
        for _ in stream_ids.clone() {
            let frame = tokio::time::timeout(WAIT, self.client.next())
                .await
                .expect("every request must be answered")
                .expect("the server closed the connection")
                .unwrap();
            assert_eq!(
                frame.header.opcode,
                Opcode::Result,
                "stream {}: {:?}",
                frame.header.stream_id,
                frame.body
            );
            assert!(stream_ids.contains(&frame.header.stream_id));
            assert!(seen.insert(frame.header.stream_id), "answered twice");
        }
    }

    /// Send `count` queries in one socket write and wait for every result.
    async fn pipelined(&mut self, count: i16, size: usize) -> ReadCounts {
        let before = self.probe.counts();
        let mut wire = BytesMut::new();
        for stream_id in 1..=count {
            self.client
                .codec_mut()
                .encode(query(self.version, stream_id, size), &mut wire)
                .unwrap();
        }
        self.client.get_mut().write_all(&wire).await.unwrap();
        self.expect_results(1..=count).await;
        self.probe.counts().since(before)
    }

    /// Send `count` queries, each after the result of the one before.
    async fn one_at_a_time(&mut self, count: i16, size: usize) -> ReadCounts {
        let before = self.probe.counts();
        for stream_id in 1..=count {
            let mut wire = BytesMut::new();
            self.client
                .codec_mut()
                .encode(query(self.version, stream_id, size), &mut wire)
                .unwrap();
            self.client.get_mut().write_all(&wire).await.unwrap();
            self.expect_results(stream_id..=stream_id).await;
        }
        self.probe.counts().since(before)
    }
}

const FRAMES: i16 = 64;
const QUERY_SIZE: usize = 1024;

/// 64 queries of 1 KiB are 64 KiB on the wire, written at once. The
/// connection takes them a chunk per read: three reads when they have all
/// arrived, where the 8 KiB buffer took nine or more.
fn reads_a_pipelined_burst_in_few_reads(version: u8) {
    run(|pool| async move {
        let mut connection = counted_connection(version, 1024, pool).await;
        let counts = connection.pipelined(FRAMES, QUERY_SIZE).await;
        println!("cql v{version}, {FRAMES} x {QUERY_SIZE} B pipelined: {counts:?}");
        assert!(
            counts.data <= 5,
            "{FRAMES} buffered frames took {} reads",
            counts.data
        );
    });
}

/// A frame that arrives alone costs exactly one read, and that read never
/// fills its room.
fn reads_each_single_frame_once(version: u8) {
    run(|pool| async move {
        let mut connection = counted_connection(version, 1024, pool).await;
        connection.probe.forget_smallest_room();
        let counts = connection.one_at_a_time(FRAMES, QUERY_SIZE).await;
        println!("cql v{version}, {FRAMES} x {QUERY_SIZE} B one at a time: {counts:?}");
        assert_eq!(counts.data, FRAMES as usize, "one read per frame");
        assert_eq!(counts.full, 0, "a read that fills its room costs an EAGAIN");
        assert!(
            connection.probe.smallest_room() >= MIN_READ_ROOM,
            "a read was offered {} bytes of room",
            connection.probe.smallest_room()
        );
    });
}

#[test]
fn v4_connection_reads_a_pipelined_burst_in_few_reads() {
    reads_a_pipelined_burst_in_few_reads(0x04);
}

#[test]
fn v5_connection_reads_a_pipelined_burst_in_few_reads() {
    reads_a_pipelined_burst_in_few_reads(0x05);
}

#[test]
fn v4_connection_reads_each_single_frame_once() {
    reads_each_single_frame_once(0x04);
}

#[test]
fn v5_connection_reads_each_single_frame_once() {
    reads_each_single_frame_once(0x05);
}

/// Reading ahead must not admit work: with one request allowed in flight
/// and that request held, the connection stops polling its socket, so the
/// bytes of later requests stay in the kernel and none is decoded.
#[test]
fn a_paused_connection_reads_nothing_and_admits_nothing() {
    // One worker, held: the first PREPARE cannot finish.
    let workers = Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap(),
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        workers.spawn(async move {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        started_rx.await.unwrap();
        let pool = TaskPool::runtime("cql-read-buffering-paused", workers.clone());
        let mut connection = counted_connection(0x04, 1, pool).await;

        let cql = "SELECT cluster_name FROM system.local";
        let mut prepare = BytesMut::new();
        prepare.put_u32(cql.len() as u32);
        prepare.extend_from_slice(cql.as_bytes());
        // The first request takes the only permit and waits for the worker.
        let mut wire = BytesMut::new();
        connection
            .client
            .codec_mut()
            .encode(envelope(0x04, 1, Opcode::Prepare, &prepare), &mut wire)
            .unwrap();
        connection.client.get_mut().write_all(&wire).await.unwrap();
        // Bounded wait for the connection to take request 1 and pause.
        let mut settled = 0;
        let mut last = usize::MAX;
        for _ in 0..200 {
            tokio::time::sleep(Duration::from_millis(5)).await;
            let polls = connection.probe.polls();
            settled = if polls == last { settled + 1 } else { 0 };
            last = polls;
            if settled >= 10 {
                break;
            }
        }
        assert!(settled >= 10, "the connection never went quiet");

        // Eight more requests arrive while it is paused.
        let polls_before = connection.probe.polls();
        let mut wire = BytesMut::new();
        for stream_id in 2..=9 {
            connection
                .client
                .codec_mut()
                .encode(
                    envelope(0x04, stream_id, Opcode::Prepare, &prepare),
                    &mut wire,
                )
                .unwrap();
        }
        connection.client.get_mut().write_all(&wire).await.unwrap();
        let early =
            tokio::time::timeout(Duration::from_millis(300), connection.client.next()).await;
        assert!(early.is_err(), "nothing may be answered while paused");
        assert_eq!(
            connection.probe.polls(),
            polls_before,
            "a paused connection must not read from its socket"
        );
        assert!(
            workers.metrics().num_alive_tasks() <= 2,
            "only the held request may be in flight"
        );

        // Releasing the worker drains all nine, in order of admission.
        release_tx.send(()).unwrap();
        connection.expect_results(1..=9).await;
    });
}

// ---------------------------------------------------------------------------
// Decoding is unchanged
// ---------------------------------------------------------------------------

/// Frame limit used by the codec-level tests: large enough for a frame of
/// several chunks and several v5 segments, small enough to go over.
const MAX_FRAME: u32 = 512 * 1024;

/// Largest frame the limits admit on the wire: a v4 envelope at the limit
/// (a v5 segment is at most `V5_MAX_PAYLOAD` plus 12 bytes, which is less).
fn read_buffer_bound() -> usize {
    const { assert!(V5_MAX_PAYLOAD + 12 < HEADER_SIZE + MAX_FRAME as usize) };
    4 * (HEADER_SIZE + MAX_FRAME as usize) + 2 * READ_CHUNK
}

#[derive(Clone, Copy, Debug)]
struct Mode {
    v5: bool,
    compression: Option<Compression>,
}

/// The last mode is v5 with Snappy configured. The server refuses that at
/// STARTUP (v5 defines LZ4 only); a codec configured that way sends its
/// segments uncompressed, and must still round-trip (CQL-36, t_ce3cafd7).
const MODES: [Mode; 6] = [
    Mode {
        v5: false,
        compression: None,
    },
    Mode {
        v5: false,
        compression: Some(Compression::Lz4),
    },
    Mode {
        v5: false,
        compression: Some(Compression::Snappy),
    },
    Mode {
        v5: true,
        compression: None,
    },
    Mode {
        v5: true,
        compression: Some(Compression::Lz4),
    },
    Mode {
        v5: true,
        compression: Some(Compression::Snappy),
    },
];

impl Mode {
    fn codec(self) -> CqlCodec {
        let mut codec = CqlCodec::new(MAX_FRAME);
        if let Some(compression) = self.compression {
            codec.set_compression(compression);
        }
        if self.v5 {
            codec.enable_v5_framing();
        }
        codec
    }

    fn version(self) -> u8 {
        if self.v5 {
            0x05
        } else {
            0x04
        }
    }
}

/// A body of `len` bytes: even stream ids compress well, odd ones do not,
/// so both the compressed and the stored form of each mode are exercised.
fn body(stream_id: i16, len: usize) -> Vec<u8> {
    if stream_id % 2 == 0 {
        vec![b'a' + (stream_id as u8 % 20); len]
    } else {
        let mut state = 0x9E37_79B9u32 ^ (stream_id as u32);
        (0..len)
            .map(|_| {
                state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                (state >> 24) as u8
            })
            .collect()
    }
}

/// The wire bytes of one frame per length, as a peer in `mode` sends them.
fn stream(mode: Mode, body_lens: &[usize]) -> Vec<u8> {
    let mut codec = mode.codec();
    let mut wire = BytesMut::new();
    for (i, len) in body_lens.iter().enumerate() {
        let stream_id = i as i16 + 1;
        codec
            .encode(
                envelope(
                    mode.version(),
                    stream_id,
                    Opcode::Query,
                    &body(stream_id, *len),
                ),
                &mut wire,
            )
            .unwrap();
    }
    wire.to_vec()
}

/// What a stream decoded to: each frame, then the error if it ended in one.
#[derive(Debug, PartialEq)]
struct Decoded {
    frames: Vec<(FrameHeader, Vec<u8>)>,
    error: Option<String>,
}

/// The reference: the whole stream in one buffer, decoded until it yields
/// nothing more. No read is made, so read buffering cannot take part.
fn decode_at_once(mode: Mode, wire: &[u8]) -> Decoded {
    let mut codec = mode.codec();
    let mut src = BytesMut::from(wire);
    let mut decoded = Decoded {
        frames: Vec::new(),
        error: None,
    };
    // Bounded: every frame consumes at least one byte of `wire`.
    for _ in 0..=wire.len() {
        match codec.decode(&mut src) {
            Ok(Some(frame)) => decoded.frames.push((frame.header, frame.body.to_vec())),
            Ok(None) => return decoded,
            Err(error) => {
                decoded.error = Some(error.to_string());
                return decoded;
            }
        }
    }
    panic!("the decoder returned more frames than the stream has bytes");
}

/// A byte stream that hands out `wire` in reads of the scripted sizes (the
/// last size repeats), then reports end of stream, or stays open and
/// pending when `stays_open` is set.
struct ScriptedReader {
    wire: Vec<u8>,
    at: usize,
    sizes: Vec<usize>,
    reads: usize,
    stays_open: bool,
}

impl ScriptedReader {
    fn new(wire: Vec<u8>, sizes: &[usize]) -> Self {
        assert!(!sizes.is_empty() && sizes.iter().all(|size| *size > 0));
        Self {
            wire,
            at: 0,
            sizes: sizes.to_vec(),
            reads: 0,
            stays_open: false,
        }
    }
}

impl AsyncRead for ScriptedReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.at == self.wire.len() && self.stays_open {
            return Poll::Pending;
        }
        let size = self.sizes[self.reads.min(self.sizes.len() - 1)];
        let n = size.min(buf.remaining()).min(self.wire.len() - self.at);
        let at = self.at;
        buf.put_slice(&self.wire[at..at + n]);
        self.at += n;
        self.reads += 1;
        Poll::Ready(Ok(()))
    }
}

/// Decode `wire` through `FramedRead`, as a connection does, delivered in
/// reads of `sizes`. Returns what was decoded and the largest capacity the
/// read buffer reached. `hold_frames` keeps every body alive, as a slow
/// request does, so the buffer can never reuse an allocation.
fn decode_in_reads(
    mode: Mode,
    wire: &[u8],
    sizes: &[usize],
    hold_frames: bool,
) -> (Decoded, usize) {
    let mut framed = FramedRead::new(ScriptedReader::new(wire.to_vec(), sizes), mode.codec());
    let mut decoded = Decoded {
        frames: Vec::new(),
        error: None,
    };
    let mut held = Vec::new();
    let mut largest = framed.read_buffer().capacity();
    // Bounded by the stream: every poll consumes bytes or ends it.
    loop {
        let next = framed
            .next()
            .now_or_never()
            .expect("the scripted stream is never pending");
        largest = largest.max(framed.read_buffer().capacity());
        match next {
            Some(Ok(frame)) => {
                decoded
                    .frames
                    .push((frame.header.clone(), frame.body.to_vec()));
                if hold_frames {
                    held.push(frame);
                }
            }
            Some(Err(error)) => {
                decoded.error = Some(error.to_string());
                let after = framed.next().now_or_never().expect("never pending");
                assert!(after.is_none(), "a frame was decoded after an error");
                break;
            }
            None => break,
        }
    }
    (decoded, largest)
}

/// Decoding in reads of `sizes` must equal decoding the stream at once.
fn assert_decodes_the_same(mode: Mode, wire: &[u8], sizes: &[usize], hold_frames: bool) -> Decoded {
    let reference = decode_at_once(mode, wire);
    let (decoded, largest) = decode_in_reads(mode, wire, sizes, hold_frames);
    assert_eq!(decoded, reference, "{mode:?}, reads of {sizes:?}");
    assert!(
        largest <= read_buffer_bound(),
        "{mode:?}: read buffer reached {largest} bytes, reads of {sizes:?}"
    );
    decoded
}

/// Zero-length, tiny and small bodies cut in two at every byte: inside each
/// header and checksum, at their ends, inside each body and between frames.
#[test]
fn every_split_decodes_the_same_frames() {
    for mode in MODES {
        let lens = [0, 5, 300, 0, 1, 64];
        let wire = stream(mode, &lens);
        for cut in 1..wire.len() {
            let decoded = assert_decodes_the_same(mode, &wire, &[cut, wire.len()], false);
            assert_eq!(decoded.frames.len(), lens.len(), "{mode:?}, cut at {cut}");
            assert_eq!(decoded.error, None, "{mode:?}, cut at {cut}");
        }
    }
}

#[test]
fn one_byte_at_a_time_decodes_the_same_frames() {
    for mode in MODES {
        let lens = [0, 5, 300, 0, 1, 64];
        let wire = stream(mode, &lens);
        let decoded = assert_decodes_the_same(mode, &wire, &[1], true);
        assert_eq!(decoded.frames.len(), lens.len(), "{mode:?}");
        assert_eq!(decoded.error, None, "{mode:?}");
    }
}

/// Bodies of several chunks (in v5, several segments) between small ones,
/// in reads smaller and larger than a chunk, with bodies dropped and held.
#[test]
fn frames_larger_than_a_chunk_decode_the_same_frames() {
    let lens = [
        10,
        2 * READ_CHUNK + 7,
        0,
        V5_MAX_PAYLOAD + 5000,
        3 * READ_CHUNK,
        40,
    ];
    for mode in MODES {
        let wire = stream(mode, &lens);
        for sizes in [
            vec![1000],
            vec![READ_CHUNK],
            vec![usize::MAX],
            vec![1, 70_000, 3],
        ] {
            for hold_frames in [false, true] {
                let decoded = assert_decodes_the_same(mode, &wire, &sizes, hold_frames);
                let got: Vec<usize> = decoded.frames.iter().map(|(_, body)| body.len()).collect();
                assert_eq!(got, lens, "{mode:?}");
                for (i, (_, got)) in decoded.frames.iter().enumerate() {
                    assert_eq!(got, &body(i as i16 + 1, lens[i]), "{mode:?}, frame {i}");
                }
                assert_eq!(decoded.error, None, "{mode:?}");
            }
        }
    }
}

/// A v4 envelope over the frame limit fails with the same error at any
/// split, and the good frame after it is not decoded.
#[test]
fn an_oversized_v4_frame_fails_the_same_way_and_ends_the_stream() {
    let mode = MODES[0];
    let mut wire = stream(mode, &[20]);
    let mut header = BytesMut::new();
    FrameHeader {
        version: 0x04,
        flags: 0,
        stream_id: 2,
        opcode: Opcode::Query,
        length: MAX_FRAME + 1,
    }
    .encode(&mut header);
    wire.extend_from_slice(&header);
    wire.extend_from_slice(&[7u8; 64]);
    wire.extend(stream(mode, &[20]));
    let expected = CqlError::Protocol(format!(
        "frame body too large: {} bytes (max {MAX_FRAME})",
        MAX_FRAME + 1
    ))
    .to_string();
    for cut in 1..wire.len() {
        let decoded = assert_decodes_the_same(mode, &wire, &[cut, wire.len()], false);
        assert_eq!(decoded.frames.len(), 1, "cut at {cut}");
        assert_eq!(decoded.error.as_deref(), Some(expected.as_str()));
    }
    // A body of exactly the limit is still accepted.
    let at_limit = stream(mode, &[MAX_FRAME as usize, 3]);
    let decoded = assert_decodes_the_same(mode, &at_limit, &[50_000], false);
    assert_eq!(decoded.frames.len(), 2);
    assert_eq!(decoded.error, None);
}

/// A v5 segment with a flipped bit in its header (CRC24) or its payload
/// (CRC32) fails with the same error at any split, and the good segment
/// after it is not decoded.
#[test]
fn a_corrupt_v5_segment_fails_the_same_way_and_ends_the_stream() {
    for mode in [MODES[3], MODES[4]] {
        let first = stream(mode, &[20]).len();
        let clean = stream(mode, &[20, 301, 20]);
        for (flip_at, expected) in [(first, "CRC24 mismatch"), (first + 10, "CRC32 mismatch")] {
            let mut wire = clean.clone();
            wire[flip_at] ^= 0x01;
            for cut in 1..wire.len() {
                let decoded = assert_decodes_the_same(mode, &wire, &[cut, wire.len()], false);
                assert_eq!(decoded.frames.len(), 1, "{mode:?}, cut at {cut}");
                let error = decoded.error.expect("the stream must fail");
                assert!(error.contains(expected), "{mode:?}: {error}");
            }
        }
    }
}

#[test]
fn an_unsupported_version_fails_the_same_way_and_ends_the_stream() {
    let mode = MODES[0];
    let mut wire = stream(mode, &[20]);
    let mut bad = stream(mode, &[20]);
    bad[0] = 0x06;
    wire.extend(bad);
    wire.extend(stream(mode, &[20]));
    let expected = CqlError::from(crate::error::CqlErrorKind::ProtocolVersionMismatch {
        requested: 0x06,
        supported: 0x05,
    })
    .to_string();
    for cut in 1..wire.len() {
        let decoded = assert_decodes_the_same(mode, &wire, &[cut, wire.len()], false);
        assert_eq!(decoded.frames.len(), 1, "cut at {cut}");
        assert_eq!(decoded.error.as_deref(), Some(expected.as_str()));
    }
}

/// A stream that ends inside a header or a body ends as before: the
/// complete frames are decoded and the partial one is dropped without an
/// error (`CqlCodec::decode_eof`).
#[test]
fn eof_inside_a_frame_ends_the_stream_as_before() {
    for mode in MODES {
        let first = stream(mode, &[20]).len();
        let whole = stream(mode, &[20, 301]);
        for end in [first + 1, first + 5, whole.len() - 3, whole.len() - 1] {
            let decoded = assert_decodes_the_same(mode, &whole[..end], &[7], false);
            assert_eq!(decoded.frames.len(), 1, "{mode:?}, stream of {end} bytes");
            assert_eq!(decoded.error, None, "{mode:?}, stream of {end} bytes");
        }
    }
}

/// A complete frame already in the buffer is returned by the next poll with
/// no further read, even though the socket has nothing more to give.
#[test]
fn a_buffered_frame_is_returned_without_another_read() {
    for mode in MODES {
        let mut wire = stream(mode, &[100, 101, 100]);
        let partial = stream(mode, &[101]);
        wire.extend_from_slice(&partial[..partial.len() / 2]);
        let mut reader = ScriptedReader::new(wire, &[usize::MAX]);
        reader.stays_open = true;
        let mut framed = FramedRead::new(reader, mode.codec());
        for stream_id in 1..=3i16 {
            let frame = framed
                .next()
                .now_or_never()
                .expect("a buffered frame must not wait for the socket")
                .unwrap()
                .unwrap();
            assert_eq!(frame.header.stream_id, stream_id, "{mode:?}");
            assert_eq!(framed.get_ref().reads, 1, "one read brought all three");
        }
        assert!(
            framed.next().now_or_never().is_none(),
            "the incomplete fourth frame waits for its bytes"
        );
    }
}

/// The worst peers for the read buffer: one that sends a byte per read, one
/// that sends frames at the limit, and one that sends the header of a frame
/// at the limit and then stalls. With every body held alive the buffer can
/// never reuse an allocation.
#[test]
fn read_buffer_stays_within_its_bound() {
    let bound = read_buffer_bound();
    let limit = MAX_FRAME as usize;
    let cases: [(&[usize], &[usize]); 4] = [
        (&[0, 9, 4000, 0, 70_000, 12], &[1]),
        (&[limit, limit, 3, limit], &[30_000]),
        (&[limit, 1, limit - 1, 0, limit], &[usize::MAX]),
        (&[5, limit, 5, limit], &[HEADER_SIZE, 1, 100_000]),
    ];
    for mode in [MODES[0], MODES[3]] {
        for (lens, sizes) in cases {
            for hold_frames in [false, true] {
                let wire = stream(mode, lens);
                let (decoded, largest) = decode_in_reads(mode, &wire, sizes, hold_frames);
                assert_eq!(decoded.frames.len(), lens.len(), "{mode:?}");
                assert!(
                    largest <= bound,
                    "{mode:?}: {largest} > {bound}: {lens:?} in reads of {sizes:?}"
                );
            }
        }
    }
    // A v4 header that declares a body at the limit, and nothing after it.
    let mut stalled = stream(MODES[0], &[limit]);
    stalled.truncate(HEADER_SIZE);
    let mut reader = ScriptedReader::new(stalled, &[usize::MAX]);
    reader.stays_open = true;
    let mut framed = FramedRead::new(reader, MODES[0].codec());
    assert!(framed.next().now_or_never().is_none());
    assert!(framed.read_buffer().capacity() <= bound);
}

fn body_len() -> impl Strategy<Value = usize> {
    prop_oneof![
        4 => Just(0usize),
        8 => 1usize..64,
        6 => 64usize..9000,
        2 => (READ_CHUNK - 100)..(READ_CHUNK + 100),
        1 => READ_CHUNK..(MAX_FRAME as usize + 1),
    ]
}

fn read_size() -> impl Strategy<Value = usize> {
    prop_oneof![
        3 => 1usize..8,
        3 => 8usize..40,
        3 => 100usize..20_000,
        1 => 20_000usize..200_000,
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    /// Any batch of frames in any mode, delivered in reads of any sizes,
    /// with bodies dropped or held, and with the stream cut short or not:
    /// the frames, their order and their bytes are those of decoding the
    /// stream at once, and the read buffer stays within its bound.
    #[test]
    fn any_stream_at_any_split_decodes_the_same_frames(
        lens in proptest::collection::vec(body_len(), 1..16),
        sizes in proptest::collection::vec(read_size(), 1..40),
        mode in 0usize..MODES.len(),
        hold_frames in any::<bool>(),
        truncate_by in 0usize..60,
    ) {
        let mode = MODES[mode];
        let mut wire = stream(mode, &lens);
        // Half the cases also end the stream inside the last frame.
        if truncate_by % 2 == 1 {
            let keep = wire.len().saturating_sub(truncate_by);
            wire.truncate(keep);
        }
        let decoded = assert_decodes_the_same(mode, &wire, &sizes, hold_frames);
        prop_assert_eq!(decoded.error, None);
        if truncate_by % 2 == 0 {
            prop_assert_eq!(decoded.frames.len(), lens.len());
        }
    }
}

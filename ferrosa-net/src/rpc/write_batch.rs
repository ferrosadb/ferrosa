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

//! Module: Coalesce the frames that are ready on a connection into one socket write.
//! Correctness: A frame never waits for one that is not already queued; order, bytes and errors are those of per-frame sends.
//! Last revised: 2026-12-11
//! Last changed: The counting test stream also serves the `bench-support` feature, and can count without recording.

use futures::stream::{SplitSink, SplitStream};
use futures::{Sink, SinkExt, StreamExt};
use tokio::sync::mpsc;
use tokio_util::codec::Framed;

use crate::codec::{Frame, InternodeCodec};

/// Most frames encoded into the write buffer before it is flushed.
///
/// One flush is one `write` system call when the socket takes the whole
/// buffer, so this is the largest number of frames one call can carry. It is
/// also the longest a writer goes without looking at its close signal or
/// letting the runtime schedule another task. 64 covers the frames a
/// connection normally has queued (a client connection multiplexes up to 128
/// requests of one CQL connection across a few lanes; the server's response
/// channel holds 64) while keeping the extra frames held outside the bounded
/// channel, and so outside its backpressure, to one batch.
pub(crate) const MAX_COALESCED_FRAMES: usize = 64;

/// Most bytes held in the write buffer before it is flushed.
///
/// 64 KiB is about one socket send buffer, so a larger batch would be split
/// by the kernel into several writes anyway and would only hold more memory
/// per connection. A frame is always encoded whole, so the buffer can pass
/// this by one frame; the next frame then waits for the flush.
///
/// `Framed` enforces it: [`split_coalescing`] installs it as the
/// backpressure boundary, and `feed` flushes a buffer at or past the
/// boundary before it encodes another frame.
pub(crate) const MAX_COALESCED_BYTES: usize = 64 * 1024;

type FramedSink<S> = SplitSink<Framed<S, InternodeCodec>, Frame>;
type FramedStream<S> = SplitStream<Framed<S, InternodeCodec>>;

/// Split a handshaken connection for a writer that uses
/// [`write_ready_frames`].
///
/// `Framed` flushes on its own once its write buffer reaches its
/// backpressure boundary. The default, 8 KiB, would cut a batch of small
/// frames into several writes; this sets it to [`MAX_COALESCED_BYTES`].
pub(crate) fn split_coalescing<S>(
    mut framed: Framed<S, InternodeCodec>,
) -> (FramedSink<S>, FramedStream<S>)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite,
{
    framed.set_backpressure_boundary(crate::tunables::net_tunables().write_batch_max_bytes);
    framed.split()
}

/// Encode `first` and every frame already queued in `rx` into the sink's
/// buffer, then flush once. Returns the number of frames written.
///
/// It never waits for a frame: the batch ends the moment the channel is
/// empty, or at [`MAX_COALESCED_FRAMES`]. The sink flushes earlier, inside
/// `feed`, when its buffer reaches [`MAX_COALESCED_BYTES`]. Frames keep
/// their queue order. `account` sees each frame before it is encoded.
///
/// On an encode or write error the frames already encoded are still flushed
/// (as they would have been sent one by one), and the first error is
/// returned; the caller closes the connection.
pub(crate) async fn write_ready_frames<Si>(
    sink: &mut Si,
    rx: &mut mpsc::Receiver<Frame>,
    first: Frame,
    mut account: impl FnMut(&Frame),
) -> Result<usize, Si::Error>
where
    Si: Sink<Frame> + Unpin,
{
    let max_frames = crate::tunables::net_tunables().write_batch_max_frames;
    let mut frames = 0usize;
    let mut fed = Ok(());
    let mut next = Some(first);
    while let Some(frame) = next.take() {
        account(&frame);
        if let Err(error) = sink.feed(frame).await {
            fed = Err(error);
            break;
        }
        frames += 1;
        if frames >= max_frames {
            break;
        }
        // `Err` is not a failure here: `Empty` means nothing else is ready,
        // and `Disconnected` is seen by the caller's next `recv`, which ends
        // its loop.
        next = rx.try_recv().ok();
    }
    let flushed = sink.flush().await;
    fed?;
    flushed?;
    debug_assert!(
        frames >= 1,
        "a batch that reported no error wrote its first frame"
    );
    Ok(frames)
}

#[cfg(any(test, feature = "bench-support"))]
pub(crate) mod test_io {
    //! A byte stream that counts and records what is written to it.

    use std::pin::Pin;
    use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll};

    use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

    const WRITES_FAIL: u8 = 1;
    const WRITES_STALL: u8 = 2;

    #[derive(Default)]
    struct Shared {
        writes: AtomicUsize,
        bytes: AtomicUsize,
        /// Off for benchmarks, which write far more than a test should hold.
        record: bool,
        written: Mutex<Vec<u8>>,
        mode: AtomicU8,
    }

    /// The test's view of a [`CountingStream`] after it moved into a codec.
    #[derive(Clone)]
    pub(crate) struct WriteProbe(Arc<Shared>);

    impl WriteProbe {
        /// `poll_write` calls that accepted bytes: one per socket write.
        pub(crate) fn writes(&self) -> usize {
            self.0.writes.load(Ordering::SeqCst)
        }

        #[cfg_attr(not(test), allow(dead_code))] // test-only; benches count
        pub(crate) fn bytes(&self) -> Vec<u8> {
            assert!(
                self.0.record,
                "this stream counts bytes but does not record them"
            );
            self.0.written.lock().unwrap().clone()
        }

        /// Bytes accepted by `poll_write` so far.
        #[cfg_attr(not(feature = "bench-support"), allow(dead_code))] // bench_support only
        pub(crate) fn bytes_len(&self) -> usize {
            self.0.bytes.load(Ordering::SeqCst)
        }

        /// Every later write fails with `BrokenPipe`.
        #[cfg_attr(not(test), allow(dead_code))] // test-only; benches count
        pub(crate) fn fail_writes(&self) {
            self.0.mode.store(WRITES_FAIL, Ordering::SeqCst);
        }

        /// Every later write stays pending: a peer that stopped reading.
        #[cfg_attr(not(test), allow(dead_code))] // test-only; benches count
        pub(crate) fn stall_writes(&self) {
            self.0.mode.store(WRITES_STALL, Ordering::SeqCst);
        }
    }

    pub(crate) struct CountingStream<S> {
        inner: S,
        shared: Arc<Shared>,
    }

    impl<S> CountingStream<S> {
        /// Count writes and bytes, and record the bytes.
        #[cfg_attr(not(test), allow(dead_code))]
        pub(crate) fn new(inner: S) -> (Self, WriteProbe) {
            Self::with_recording(inner, true)
        }

        /// Count writes and bytes without keeping the bytes.
        #[cfg_attr(test, allow(dead_code))]
        pub(crate) fn counting_only(inner: S) -> (Self, WriteProbe) {
            Self::with_recording(inner, false)
        }

        fn with_recording(inner: S, record: bool) -> (Self, WriteProbe) {
            let shared = Arc::new(Shared {
                record,
                ..Shared::default()
            });
            (
                Self {
                    inner,
                    shared: shared.clone(),
                },
                WriteProbe(shared),
            )
        }
    }

    impl<S: AsyncRead + Unpin> AsyncRead for CountingStream<S> {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_read(cx, buf)
        }
    }

    impl<S: AsyncWrite + Unpin> AsyncWrite for CountingStream<S> {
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
                WRITES_STALL => return Poll::Pending,
                _ => {}
            }
            let poll = Pin::new(&mut self.inner).poll_write(cx, buf);
            if let Poll::Ready(Ok(n)) = &poll {
                self.shared.writes.fetch_add(1, Ordering::SeqCst);
                self.shared.bytes.fetch_add(*n, Ordering::SeqCst);
                if self.shared.record {
                    self.shared
                        .written
                        .lock()
                        .unwrap()
                        .extend_from_slice(&buf[..*n]);
                }
            }
            poll
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::{Bytes, BytesMut};
    use tokio_util::codec::Encoder;

    use super::test_io::CountingStream;
    use super::*;
    use crate::codec::{FrameHeader, Lane, MsgType};
    use crate::config::NetConfig;
    use crate::error::NetErrorKind;
    use crate::handshake::accept_handshake;
    use crate::message::Message;
    use crate::rpc::client::{BandwidthMetrics, RpcClient};
    use crate::rpc::handler::PeerId;
    use crate::rpc::server::write_responses;

    const MAX_BODY: u32 = 16 * 1024 * 1024;
    const DUPLEX: usize = 4 << 20;

    fn peer_addr() -> std::net::SocketAddr {
        "127.0.0.1:7997".parse().unwrap()
    }

    fn peer_id() -> PeerId {
        (uuid::Uuid::nil(), peer_addr())
    }

    /// A response frame whose body identifies it, `body_len` bytes long.
    fn response(stream_id: u32, body_len: usize) -> Frame {
        let body: Vec<u8> = (0..body_len)
            .map(|i| (i as u8) ^ (stream_id as u8))
            .collect();
        Frame {
            header: FrameHeader::new(
                MsgType::Pong,
                Lane::Data,
                stream_id,
                u32::try_from(body_len).unwrap(),
            ),
            body: Bytes::from(body),
        }
    }

    /// What per-frame sends put on the wire: each frame encoded on its own,
    /// in order.
    fn unbatched_encoding(frames: impl IntoIterator<Item = Frame>) -> Vec<u8> {
        let mut codec = InternodeCodec::new(MAX_BODY);
        let mut wire = BytesMut::new();
        for frame in frames {
            codec.encode(frame, &mut wire).unwrap();
        }
        wire.to_vec()
    }

    /// Run the server's response writer over `count` frames that are all
    /// queued before it starts; return (socket writes, bytes written).
    async fn write_queued_responses(count: u32, body_len: usize) -> (usize, Vec<u8>) {
        let (io, _peer) = tokio::io::duplex(DUPLEX);
        let (io, probe) = CountingStream::new(io);
        let (sink, _stream) = split_coalescing(Framed::new(io, InternodeCodec::new(MAX_BODY)));
        let (tx, rx) = mpsc::channel(1024);
        for stream_id in 1..=count {
            tx.try_send(response(stream_id, body_len)).unwrap();
        }
        drop(tx);
        write_responses(sink, rx, Arc::new(BandwidthMetrics::new()), peer_id()).await;
        (probe.writes(), probe.bytes())
    }

    #[tokio::test]
    async fn server_responses_ready_together_share_one_socket_write() {
        let (writes, bytes) = write_queued_responses(10, 32).await;
        assert_eq!(
            bytes,
            unbatched_encoding((1..=10).map(|id| response(id, 32))),
            "the wire must carry the per-frame encodings, in queue order"
        );
        assert_eq!(writes, 1, "ten ready responses must share one socket write");
    }

    #[tokio::test]
    async fn server_single_ready_response_is_written_without_waiting_for_another() {
        let (io, peer) = tokio::io::duplex(DUPLEX);
        let (io, probe) = CountingStream::new(io);
        let (sink, _stream) = split_coalescing(Framed::new(io, InternodeCodec::new(MAX_BODY)));
        // The sender stays open and sends nothing more: the writer has no
        // second frame to wait for.
        let (tx, rx) = mpsc::channel(64);
        let writer = tokio::spawn(write_responses(
            sink,
            rx,
            Arc::new(BandwidthMetrics::new()),
            peer_id(),
        ));
        tx.send(response(7, 32)).await.unwrap();

        let mut reader = Framed::new(peer, InternodeCodec::new(MAX_BODY));
        let frame = tokio::time::timeout(Duration::from_secs(5), reader.next())
            .await
            .expect("a lone response must reach the wire while the channel stays open")
            .unwrap()
            .unwrap();
        assert_eq!(frame.header.stream_id, 7);
        assert_eq!(frame.body, response(7, 32).body);
        assert_eq!(probe.writes(), 1);
        assert!(
            !writer.is_finished(),
            "the writer keeps serving the channel"
        );
        drop(tx);
        writer.await.unwrap();
    }

    #[tokio::test]
    async fn server_frame_bound_splits_a_long_queue_and_loses_nothing() {
        let count = u32::try_from(MAX_COALESCED_FRAMES).unwrap() + 5;
        let (writes, bytes) = write_queued_responses(count, 16).await;
        assert_eq!(
            bytes,
            unbatched_encoding((1..=count).map(|id| response(id, 16)))
        );
        assert_eq!(
            writes, 2,
            "{count} ready frames are one full batch and one short one"
        );
    }

    #[tokio::test]
    async fn server_byte_bound_splits_large_frames_and_loses_nothing() {
        // 40 KiB frames against a 64 KiB bound: two frames pass the bound and
        // the third waits for their flush, so five frames go out as 2 + 2 + 1.
        // (At the codec's default 8 KiB boundary every frame would flush
        // alone: five writes.)
        const BODY: usize = 40 * 1024;
        const { assert!(BODY < MAX_COALESCED_BYTES && 2 * BODY >= MAX_COALESCED_BYTES) };
        let (writes, bytes) = write_queued_responses(5, BODY).await;
        assert_eq!(
            bytes,
            unbatched_encoding((1..=5).map(|id| response(id, BODY)))
        );
        assert_eq!(writes, 3);
    }

    #[tokio::test]
    async fn server_write_error_mid_batch_closes_the_writer() {
        let (io, _peer) = tokio::io::duplex(DUPLEX);
        let (io, probe) = CountingStream::new(io);
        probe.fail_writes();
        let (sink, _stream) = split_coalescing(Framed::new(io, InternodeCodec::new(MAX_BODY)));
        let (tx, rx) = mpsc::channel(64);
        for stream_id in 1..=3 {
            tx.try_send(response(stream_id, 32)).unwrap();
        }
        tokio::time::timeout(
            Duration::from_secs(5),
            write_responses(sink, rx, Arc::new(BandwidthMetrics::new()), peer_id()),
        )
        .await
        .expect("a failed write must end the writer, not hang it");
        assert_eq!(probe.writes(), 0, "no write succeeded");
        // The receiver is gone, so a handler that answers later sees its send
        // fail (and logs it) instead of queueing into a dead connection.
        assert!(tx.is_closed());
        assert!(tx.send(response(4, 32)).await.is_err());
    }

    /// A peer that stops reading must still stop the writer from taking
    /// frames without bound: it holds one batch and the channel fills.
    #[tokio::test]
    async fn server_stalled_socket_holds_one_batch_and_fills_the_channel() {
        // The client's request channel size; larger than one batch, so a
        // writer that drained the whole channel would show.
        const CHANNEL: usize = 256;
        let (io, _peer) = tokio::io::duplex(DUPLEX);
        let (io, probe) = CountingStream::new(io);
        probe.stall_writes();
        let (sink, _stream) = split_coalescing(Framed::new(io, InternodeCodec::new(MAX_BODY)));
        let (tx, rx) = mpsc::channel(CHANNEL);
        let writer = tokio::spawn(write_responses(
            sink,
            rx,
            Arc::new(BandwidthMetrics::new()),
            peer_id(),
        ));

        // The writer has not run yet: fill the channel before it does.
        let mut accepted = 0usize;
        let mut refused_in_a_row = 0;
        // Bounded: far more attempts than the writer could ever accept.
        for attempt in 0..10_000u32 {
            match tx.try_send(response(attempt, 16)) {
                Ok(()) => {
                    accepted += 1;
                    refused_in_a_row = 0;
                }
                Err(mpsc::error::TrySendError::Full(_)) => {
                    refused_in_a_row += 1;
                    if refused_in_a_row > 100 {
                        break;
                    }
                    // Let the writer take whatever it is going to take.
                    tokio::task::yield_now().await;
                }
                Err(mpsc::error::TrySendError::Closed(_)) => panic!("the writer exited"),
            }
        }
        assert_eq!(
            accepted,
            CHANNEL + MAX_COALESCED_FRAMES,
            "a stalled socket holds one batch outside the channel, then the channel fills"
        );
        assert_eq!(probe.writes(), 0);
        assert!(!writer.is_finished());
        writer.abort();
    }

    fn ping(nonce: u64) -> Message {
        Message::Ping { nonce, sent_at: 0 }
    }

    /// Connect an `RpcClient` over a counted stream to a peer that completes
    /// the handshake and hands back its side of the connection.
    async fn connected_client() -> (
        RpcClient,
        super::test_io::WriteProbe,
        Framed<tokio::io::DuplexStream, InternodeCodec>,
    ) {
        let (client_io, server_io) = tokio::io::duplex(DUPLEX);
        let (client_io, probe) = CountingStream::new(client_io);
        let server = tokio::spawn(async move {
            let config = NetConfig::default();
            let mut framed =
                Framed::new(server_io, InternodeCodec::new(config.max_frame_body_size));
            accept_handshake(&mut framed, &config, uuid::Uuid::new_v4())
                .await
                .unwrap();
            framed
        });
        let client = RpcClient::connect_over_stream(
            Arc::new(NetConfig::default()),
            uuid::Uuid::new_v4(),
            peer_addr(),
            client_io,
        )
        .await
        .unwrap();
        (client, probe, server.await.unwrap())
    }

    #[tokio::test]
    async fn client_requests_queued_together_share_one_socket_write() {
        let (client, probe, mut server) = connected_client().await;
        let writes_before = probe.writes();
        let bytes_before = probe.bytes().len();

        // On this single-threaded runtime the write loop cannot run between
        // these calls: queueing a frame does not yield.
        for nonce in 1..=10u64 {
            client.fire(ping(nonce), Lane::Data).await.unwrap();
        }

        let mut received = Vec::new();
        for _ in 0..10 {
            let frame = tokio::time::timeout(Duration::from_secs(5), server.next())
                .await
                .expect("every queued request must reach the peer")
                .unwrap()
                .unwrap();
            received.push(frame);
        }
        let nonces: Vec<u64> = received
            .iter()
            .map(
                |frame| match Message::decode(frame.header.msg_type, &mut frame.body.clone()) {
                    Ok(Message::Ping { nonce, .. }) => nonce,
                    other => panic!("expected a ping, got {other:?}"),
                },
            )
            .collect();
        assert_eq!(nonces, (1..=10).collect::<Vec<u64>>(), "queue order kept");

        // Re-encode what the peer decoded, one frame at a time, with the
        // peer's negotiated codec: the batch must be exactly those bytes.
        let mut expected = BytesMut::new();
        for frame in received {
            server.codec_mut().encode(frame, &mut expected).unwrap();
        }
        assert_eq!(probe.bytes()[bytes_before..], expected[..]);
        assert_eq!(
            probe.writes() - writes_before,
            1,
            "ten queued requests must share one socket write"
        );
    }

    /// A failed write ends the connection for the requests already waiting
    /// on it: they fail at once with "connection closed", not at their lane
    /// timeout, and the failure is not silent.
    #[tokio::test(start_paused = true)]
    async fn client_write_error_fails_pending_requests_at_once() {
        let (client, probe, _server) = connected_client().await;
        probe.fail_writes();
        let timeout = Duration::from_secs(30);
        let started = tokio::time::Instant::now();
        let failed = client.send_with_timeout(ping(1), Lane::Data, timeout).await;
        assert!(
            matches!(&failed, Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::Protocol(reason) if reason.contains("connection closed"))),
            "got {failed:?}"
        );
        assert!(
            started.elapsed() < timeout,
            "the request must fail when the write fails, not at its deadline"
        );
        assert_eq!(client.pending_len(), 0, "stream slot leaked");
        let refused = client.send_with_timeout(ping(2), Lane::Data, timeout).await;
        assert!(
            matches!(&refused, Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::Protocol(reason) if reason.contains("connection closed"))),
            "got {refused:?}"
        );
    }
}

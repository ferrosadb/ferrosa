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

//! Module: Count the socket reads the internode readers make per inbound frame.
//! Correctness: Reads are counted at the production reader entry points over real loopback sockets; a count never decides what is decoded.
//! Last revised: 2026-12-10
//! Last changed: Add read-count tests for the RPC server reader and the RPC client reader.

use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures::StreamExt;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::{Encoder, Framed};

use super::RpcServer;
use crate::codec::{Frame, FrameHeader, InternodeCodec, Lane, MsgType, MIN_READ_ROOM};
use crate::config::NetConfig;
use crate::handshake::{accept_handshake, initiate_handshake};
use crate::message::Message;
use crate::rpc::client::RpcClient;
use crate::rpc::handler::{HandlerRegistry, PeerId, RpcHandler};

const WAIT: Duration = Duration::from_secs(10);

#[derive(Default)]
struct Counts {
    data_reads: AtomicUsize,
    full_reads: AtomicUsize,
    pending_polls: AtomicUsize,
    smallest_room: AtomicUsize,
}

/// What a [`CountingReader`] saw, read from outside the connection.
#[derive(Clone)]
pub(crate) struct ReadProbe(Arc<Counts>);

/// One snapshot of a [`ReadProbe`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ReadCounts {
    /// `poll_read` calls that returned bytes. On a socket each is one
    /// `recv` system call.
    pub(crate) data: usize,
    /// Of those, the reads that filled all the room they were given. The
    /// runtime cannot tell that such a read emptied the socket, so the next
    /// poll makes one more `recv`. When more bytes were waiting that is a
    /// useful read; when the frame arrived alone it returns `EAGAIN`.
    pub(crate) full: usize,
    /// `poll_read` calls that returned `Pending`.
    pub(crate) pending: usize,
}

impl ReadProbe {
    pub(crate) fn counts(&self) -> ReadCounts {
        ReadCounts {
            data: self.0.data_reads.load(Ordering::SeqCst),
            full: self.0.full_reads.load(Ordering::SeqCst),
            pending: self.0.pending_polls.load(Ordering::SeqCst),
        }
    }

    /// The least room any read was offered since the last
    /// [`Self::forget_smallest_room`].
    pub(crate) fn smallest_room(&self) -> usize {
        self.0.smallest_room.load(Ordering::SeqCst)
    }

    pub(crate) fn forget_smallest_room(&self) {
        self.0.smallest_room.store(usize::MAX, Ordering::SeqCst);
    }
}

impl ReadCounts {
    pub(crate) fn since(self, earlier: ReadCounts) -> ReadCounts {
        ReadCounts {
            data: self.data - earlier.data,
            full: self.full - earlier.full,
            pending: self.pending - earlier.pending,
        }
    }
}

/// A byte stream that counts the reads made on it and changes nothing.
pub(crate) struct CountingReader<S> {
    inner: S,
    counts: Arc<Counts>,
}

impl<S> CountingReader<S> {
    pub(crate) fn new(inner: S) -> (Self, ReadProbe) {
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
        let poll = Pin::new(&mut self.inner).poll_read(cx, buf);
        match &poll {
            Poll::Ready(Ok(())) => {
                let n = buf.filled().len() - before;
                if n > 0 {
                    self.counts.data_reads.fetch_add(1, Ordering::SeqCst);
                    self.counts.smallest_room.fetch_min(room, Ordering::SeqCst);
                    if n == room {
                        self.counts.full_reads.fetch_add(1, Ordering::SeqCst);
                    }
                }
            }
            Poll::Ready(Err(_)) => {}
            Poll::Pending => {
                self.counts.pending_polls.fetch_add(1, Ordering::SeqCst);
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

/// A connected loopback socket pair with Nagle off, as production sets it.
async fn loopback_pair() -> (TcpStream, TcpStream, std::net::SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (dialed, accepted) = tokio::join!(TcpStream::connect(addr), listener.accept());
    let dialed = dialed.unwrap();
    let (accepted, peer_addr) = accepted.unwrap();
    dialed.set_nodelay(true).unwrap();
    accepted.set_nodelay(true).unwrap();
    (dialed, accepted, peer_addr)
}

/// Answers an opaque request (`RaftAppendEntries`) with its length, so a
/// test can send bodies of any size and see that each one arrived whole.
struct LengthHandler;

#[async_trait::async_trait]
impl RpcHandler for LengthHandler {
    async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
        match msg {
            Message::RaftAppendEntries(body) => {
                let sum: u64 = body.iter().map(|byte| u64::from(*byte)).sum();
                let mut reply = BytesMut::new();
                reply.extend_from_slice(&(body.len() as u64).to_be_bytes());
                reply.extend_from_slice(&sum.to_be_bytes());
                Some(Message::RaftAppendResponse(reply.freeze()))
            }
            _ => None,
        }
    }
}

fn request_body(stream_id: u32, body_len: usize) -> Bytes {
    (0..body_len)
        .map(|i| (i as u8).wrapping_mul(31) ^ (stream_id as u8))
        .collect::<Vec<u8>>()
        .into()
}

fn request(stream_id: u32, body_len: usize) -> Frame {
    Frame {
        header: FrameHeader::new(
            MsgType::RaftAppendEntries,
            Lane::Raft,
            stream_id,
            u32::try_from(body_len).unwrap(),
        ),
        body: request_body(stream_id, body_len),
    }
}

/// The production server reader (`RpcServer::handle_connection`) on one end
/// of a loopback socket, counted; the test holds the other end, handshaken.
async fn counted_server() -> (Framed<TcpStream, InternodeCodec>, ReadProbe) {
    let config = NetConfig::default();
    let registry = Arc::new(HandlerRegistry::new());
    registry.register(MsgType::RaftAppendEntries, Arc::new(LengthHandler));
    let server = Arc::new(RpcServer::new(
        config.clone(),
        uuid::Uuid::new_v4(),
        registry,
    ));
    let (dialed, accepted, peer_addr) = loopback_pair().await;
    let (accepted, probe) = CountingReader::new(accepted);
    tokio::spawn(async move { server.handle_connection(accepted, peer_addr).await });
    let mut client = Framed::new(dialed, InternodeCodec::new(config.max_frame_body_size));
    initiate_handshake(&mut client, &config, uuid::Uuid::new_v4())
        .await
        .unwrap();
    (client, probe)
}

/// Read one reply per stream id and check each against the request it
/// answers.
async fn expect_replies<S>(
    client: &mut Framed<S, InternodeCodec>,
    stream_ids: std::ops::RangeInclusive<u32>,
    body_len: usize,
) where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut seen = std::collections::BTreeSet::new();
    for _ in stream_ids.clone() {
        let frame = tokio::time::timeout(WAIT, client.next())
            .await
            .expect("every request must be answered")
            .expect("the server closed the connection")
            .unwrap();
        let stream_id = frame.header.stream_id;
        assert!(
            stream_ids.contains(&stream_id),
            "unknown stream {stream_id}"
        );
        let body = request_body(stream_id, body_len);
        let sum: u64 = body.iter().map(|byte| u64::from(*byte)).sum();
        let mut expected = BytesMut::new();
        expected.extend_from_slice(&(body_len as u64).to_be_bytes());
        expected.extend_from_slice(&sum.to_be_bytes());
        assert_eq!(frame.body, expected.freeze(), "stream {stream_id} body");
        assert!(seen.insert(stream_id), "stream {stream_id} answered twice");
    }
}

/// Send `count` requests in one socket write, wait for every reply, and
/// return the reads the server made for them.
async fn server_reads_for_pipelined(count: u32, body_len: usize) -> ReadCounts {
    let (mut client, probe) = counted_server().await;
    let before = probe.counts();
    let mut wire = BytesMut::new();
    for stream_id in 1..=count {
        client
            .codec_mut()
            .encode(request(stream_id, body_len), &mut wire)
            .unwrap();
    }
    client.get_mut().write_all(&wire).await.unwrap();
    expect_replies(&mut client, 1..=count, body_len).await;
    probe.counts().since(before)
}

/// Send `count` requests one at a time, each after the reply to the one
/// before, and return the reads the server made for them.
async fn server_reads_for_one_at_a_time(count: u32, body_len: usize) -> ReadCounts {
    let (mut client, probe) = counted_server().await;
    let before = probe.counts();
    for stream_id in 1..=count {
        let mut wire = BytesMut::new();
        client
            .codec_mut()
            .encode(request(stream_id, body_len), &mut wire)
            .unwrap();
        client.get_mut().write_all(&wire).await.unwrap();
        expect_replies(&mut client, stream_id..=stream_id, body_len).await;
    }
    probe.counts().since(before)
}

/// 64 requests of 1 KiB are 64 KiB on the wire, written at once: they are
/// all in the server's socket buffer when it reads. The reader must take
/// them in a few reads, not one or more per 8 KiB.
#[tokio::test]
async fn server_reads_a_pipelined_burst_in_few_reads() {
    const FRAMES: u32 = 64;
    const BODY: usize = 1024;
    let counts = server_reads_for_pipelined(FRAMES, BODY).await;
    println!("internode server, {FRAMES} x {BODY} B pipelined: {counts:?}");
    // The burst is one chunk plus 64 headers. Loopback may deliver it in
    // more than one piece, so allow a few reads; one read per 8 KiB (the
    // behaviour before) is 9 or more.
    assert!(
        counts.data <= 4,
        "{FRAMES} buffered frames took {} reads",
        counts.data
    );
}

/// Frames that arrive singly cost one read each: never a second read for
/// the body, and never a read that fills its room.
#[tokio::test]
async fn server_reads_each_single_frame_once() {
    const FRAMES: u32 = 64;
    const BODY: usize = 1024;
    let counts = server_reads_for_one_at_a_time(FRAMES, BODY).await;
    println!("internode server, {FRAMES} x {BODY} B one at a time: {counts:?}");
    assert_eq!(
        counts.data, FRAMES as usize,
        "one read per frame that arrives alone"
    );
    assert_eq!(counts.full, 0, "a read that fills its room costs an EAGAIN");
}

/// Small frames (a ping-sized body) behave the same way.
#[tokio::test]
async fn server_reads_small_frames_once_each_and_a_burst_at_once() {
    const FRAMES: u32 = 512;
    const BODY: usize = 24;
    let single = server_reads_for_one_at_a_time(FRAMES, BODY).await;
    println!("internode server, {FRAMES} x {BODY} B one at a time: {single:?}");
    assert_eq!(single.data, FRAMES as usize);
    assert_eq!(single.full, 0);

    let burst = server_reads_for_pipelined(FRAMES, BODY).await;
    println!("internode server, {FRAMES} x {BODY} B pipelined: {burst:?}");
    assert!(burst.data <= 4, "took {} reads", burst.data);
}

/// The production client reader (`RpcClient`'s read loop) on one end of a
/// loopback socket, counted; the test holds the peer's end, handshaken.
async fn counted_client() -> (RpcClient, ReadProbe, Framed<TcpStream, InternodeCodec>) {
    let (dialed, accepted, peer_addr) = loopback_pair().await;
    let (dialed, probe) = CountingReader::new(dialed);
    let peer = tokio::spawn(async move {
        let config = NetConfig::default();
        let mut framed = Framed::new(accepted, InternodeCodec::new(config.max_frame_body_size));
        accept_handshake(&mut framed, &config, uuid::Uuid::new_v4())
            .await
            .unwrap();
        framed
    });
    let client = RpcClient::connect_over_stream(
        Arc::new(NetConfig::default()),
        uuid::Uuid::new_v4(),
        peer_addr,
        dialed,
    )
    .await
    .unwrap();
    (client, probe, peer.await.unwrap())
}

/// The replica-ack path: the peer answers `count` requests in one socket
/// write. Returns the reads the client made for the replies.
async fn client_reads_for_pipelined_replies(count: u64) -> ReadCounts {
    let (client, probe, mut peer) = counted_client().await;
    let client = Arc::new(client);
    let mut waiting = Vec::new();
    for nonce in 1..=count {
        let client = client.clone();
        waiting.push(tokio::spawn(async move {
            let ping = Message::Ping { nonce, sent_at: 0 };
            (
                nonce,
                client.send_with_timeout(ping, Lane::Data, WAIT).await,
            )
        }));
    }
    let mut replies = BytesMut::new();
    for _ in 0..count {
        let frame = tokio::time::timeout(WAIT, peer.next())
            .await
            .expect("every request must reach the peer")
            .unwrap()
            .unwrap();
        let Ok(Message::Ping { nonce, .. }) =
            Message::decode(frame.header.msg_type, &mut frame.body.clone())
        else {
            panic!("expected a ping");
        };
        let pong = Message::Pong {
            nonce,
            ping_recv_at: 0,
            sent_at: 0,
        };
        let mut body = BytesMut::new();
        pong.encode(&mut body).unwrap();
        let reply = Frame {
            header: FrameHeader::new(
                MsgType::Pong,
                frame.header.lane,
                frame.header.stream_id,
                u32::try_from(body.len()).unwrap(),
            ),
            body: body.freeze(),
        };
        peer.codec_mut().encode(reply, &mut replies).unwrap();
    }
    let before = probe.counts();
    peer.get_mut().write_all(&replies).await.unwrap();
    for request in waiting {
        let (nonce, reply) = request.await.unwrap();
        match reply {
            Ok(Message::Pong { nonce: echoed, .. }) => assert_eq!(echoed, nonce),
            other => panic!("request {nonce}: {other:?}"),
        }
    }
    probe.counts().since(before)
}

/// 512 acks written at once are about 20 KiB: more than the 8 KiB the
/// reader used to take per read, and one read now.
#[tokio::test]
async fn client_reads_a_burst_of_replies_in_few_reads() {
    const REPLIES: u64 = 512;
    let counts = client_reads_for_pipelined_replies(REPLIES).await;
    println!("internode client, {REPLIES} replies pipelined: {counts:?}");
    assert!(counts.data <= 2, "took {} reads", counts.data);
}

/// Every read is offered at least `MIN_READ_ROOM`, however far the reader
/// has advanced through its buffer.
#[tokio::test]
async fn server_reads_are_never_offered_less_than_the_minimum_room() {
    let (mut client, probe) = counted_server().await;
    // The handshake is read into the buffer `Framed` starts with.
    probe.forget_smallest_room();
    for stream_id in 1..=200u32 {
        let mut wire = BytesMut::new();
        client
            .codec_mut()
            .encode(request(stream_id, 700), &mut wire)
            .unwrap();
        client.get_mut().write_all(&wire).await.unwrap();
        expect_replies(&mut client, stream_id..=stream_id, 700).await;
    }
    assert!(
        probe.smallest_room() >= MIN_READ_ROOM,
        "a read was offered {} bytes of room",
        probe.smallest_room()
    );
}

/// A self-signed certificate for `localhost`, as a server and a client
/// configuration that trusts it.
fn tls_pair() -> (tokio_rustls::TlsAcceptor, tokio_rustls::TlsConnector) {
    let generated = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let cert = rustls::pki_types::CertificateDer::from(generated.cert.der().to_vec());
    let key =
        rustls::pki_types::PrivateKeyDer::try_from(generated.signing_key.serialize_der()).unwrap();
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let server = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.clone()], key)
        .unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).unwrap();
    let client = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    (
        tokio_rustls::TlsAcceptor::from(Arc::new(server)),
        tokio_rustls::TlsConnector::from(Arc::new(client)),
    )
}

/// The same reader over a TLS stream: a burst of small frames, then frames
/// larger than a chunk, each answered with its length and checksum.
#[tokio::test]
async fn tls_stream_decodes_the_same_frames() {
    let config = NetConfig::default();
    let registry = Arc::new(HandlerRegistry::new());
    registry.register(MsgType::RaftAppendEntries, Arc::new(LengthHandler));
    let server = Arc::new(RpcServer::new(
        config.clone(),
        uuid::Uuid::new_v4(),
        registry,
    ));
    let (acceptor, connector) = tls_pair();
    let (dialed, accepted, peer_addr) = loopback_pair().await;
    let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let (dialed, accepted) =
        tokio::join!(connector.connect(name, dialed), acceptor.accept(accepted));
    let (accepted, probe) = CountingReader::new(accepted.unwrap());
    tokio::spawn(async move { server.handle_connection(accepted, peer_addr).await });
    let mut client = Framed::new(
        dialed.unwrap(),
        InternodeCodec::new(config.max_frame_body_size),
    );
    initiate_handshake(&mut client, &config, uuid::Uuid::new_v4())
        .await
        .unwrap();

    let before = probe.counts();
    let mut wire = BytesMut::new();
    for stream_id in 1..=64u32 {
        client
            .codec_mut()
            .encode(request(stream_id, 1024), &mut wire)
            .unwrap();
    }
    client.get_mut().write_all(&wire).await.unwrap();
    client.get_mut().flush().await.unwrap();
    expect_replies(&mut client, 1..=64, 1024).await;
    println!(
        "internode server over TLS, 64 x 1024 B pipelined: {:?}",
        probe.counts().since(before)
    );

    const LARGE: usize = 200 * 1024;
    let mut wire = BytesMut::new();
    for stream_id in 100..=102u32 {
        client
            .codec_mut()
            .encode(request(stream_id, LARGE), &mut wire)
            .unwrap();
    }
    client.get_mut().write_all(&wire).await.unwrap();
    client.get_mut().flush().await.unwrap();
    expect_replies(&mut client, 100..=102, LARGE).await;
}

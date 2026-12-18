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

//! Module: Check that the internode decoder's read buffering changes how bytes are read and nothing about what is decoded.
//! Correctness: Every stream decodes to the frames and the error the unbuffered decoder gives, at any split of the bytes; the read buffer stays within its bound.
//! Last revised: 2026-12-10
//! Last changed: Add differential, limit, EOF, latency and memory-bound tests for the read buffering.
//!
//! The invariants, one test or more each:
//!
//! 1. Same frames: `every_split_decodes_as_before`,
//!    `one_byte_at_a_time_decodes_as_before`,
//!    `a_frame_larger_than_a_chunk_decodes_as_before`, and the property
//!    `any_stream_at_any_split_decodes_as_before` (both frame formats, empty
//!    bodies, many frames per read, frames larger than the buffer).
//! 2. Same limits and errors, and nothing decoded after a bad frame:
//!    `an_oversized_frame_fails_as_before_and_ends_the_stream`,
//!    `a_frame_of_the_wrong_format_fails_as_before_and_ends_the_stream`.
//! 3. Bounded memory: `read_buffer_stays_within_its_bound` and the property.
//! 4. No added latency: `a_buffered_frame_is_returned_without_another_read`.
//! 5. Backpressure: the reader hands out one frame per poll and reads only
//!    when asked, as before; `rpc::write_batch` and the ferrosa-cql
//!    `connection_backpressure_*` tests hold the admission limits.
//! 6. End of stream inside a frame: `eof_inside_a_frame_fails_as_before`.
//!    TLS: `tls_stream_decodes_the_same_frames` in
//!    `rpc/read_buffering_tests.rs`.

// test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
#![allow(clippy::result_large_err)]

use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::{Buf, BytesMut};
use futures::{FutureExt, StreamExt};
use proptest::prelude::*;
use tokio::io::{AsyncRead, ReadBuf};
use tokio_util::codec::{Decoder, Encoder, FramedRead};

use super::*;

/// Body limit used here: large enough for a frame of several chunks, small
/// enough to send frames at and over it.
const MAX_BODY: u32 = 256 * 1024;

fn read_buffer_bound(max_frame_body_size: u32) -> usize {
    4 * (HEADER_SIZE + max_frame_body_size as usize) + 2 * READ_CHUNK
}

/// The decoder as it was before read buffering: it reserves exactly what the
/// current frame still needs and nothing else. The tests decode every stream
/// with this and with [`InternodeCodec`] and compare.
struct UnbufferedCodec {
    max_frame_body_size: u32,
    frame_format: WireFrameFormat,
}

impl Decoder for UnbufferedCodec {
    type Item = Frame;
    type Error = NetError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>> {
        if src.len() < HEADER_SIZE {
            return Ok(None);
        }
        let header = FrameHeader::decode(&src[..HEADER_SIZE])?;
        if header.version != self.frame_format.version() {
            let reason = match (self.frame_format, header.version) {
                (WireFrameFormat::CapnpEnvelope, LEGACY_FRAME_VERSION) => {
                    "legacy frame received on CapnProto envelope connection".to_string()
                }
                (WireFrameFormat::Legacy, CAPNP_FRAME_VERSION) => {
                    "CapnProto envelope frame received on legacy connection".to_string()
                }
                (expected, actual) => format!(
                    "internode frame version {actual} does not match negotiated format {expected:?}"
                ),
            };
            return Err(NetError::Protocol(reason));
        }
        if header.length > self.max_frame_body_size {
            return Err(NetErrorKind::FrameTooLarge {
                size: header.length,
                max: self.max_frame_body_size,
            }
            .into());
        }
        let total = HEADER_SIZE + header.length as usize;
        if src.len() < total {
            src.reserve(total - src.len());
            return Ok(None);
        }
        src.advance(HEADER_SIZE);
        let body = src.split_to(header.length as usize).freeze();
        Ok(Some(Frame { header, body }))
    }
}

/// A byte stream that hands out `wire` in reads of the scripted sizes (the
/// last size repeats), then reports end of stream. A read never returns
/// more than its size or than the room it is given.
struct ScriptedReader {
    wire: Vec<u8>,
    at: usize,
    sizes: Vec<usize>,
    reads: usize,
    /// When set, the stream stays open and pending after `wire` is spent.
    stays_open: bool,
}

impl ScriptedReader {
    fn new(wire: Vec<u8>, sizes: Vec<usize>) -> Self {
        assert!(sizes.iter().all(|size| *size > 0), "a read of 0 is EOF");
        assert!(!sizes.is_empty());
        Self {
            wire,
            at: 0,
            sizes,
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

/// What a stream decoded to: each frame, then the error if it ended in one.
#[derive(Debug, PartialEq)]
struct Decoded {
    frames: Vec<(FrameHeader, Vec<u8>)>,
    error: Option<String>,
}

/// Run a decoder over a scripted stream to its end. Returns what it decoded
/// and the largest capacity its read buffer reached. `hold_frames` keeps
/// every frame body alive, as a slow handler does, so the buffer can never
/// reuse an allocation.
fn decode_stream<D>(decoder: D, reader: ScriptedReader, hold_frames: bool) -> (Decoded, usize)
where
    D: Decoder<Item = Frame, Error = NetError> + Unpin,
{
    let mut framed = FramedRead::new(reader, decoder);
    let mut decoded = Decoded {
        frames: Vec::new(),
        error: None,
    };
    let mut held = Vec::new();
    let mut largest = framed.read_buffer().capacity();
    // The scripted stream is never pending, so each poll is ready. Bounded
    // by the stream: every poll consumes bytes or ends it.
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
                // Nothing after a bad frame is decoded: the stream ends.
                let after = framed.next().now_or_never().expect("never pending");
                assert!(after.is_none(), "a frame was decoded after an error");
                break;
            }
            None => break,
        }
    }
    (decoded, largest)
}

fn frame(format: WireFrameFormat, stream_id: u32, body_len: usize) -> Vec<u8> {
    let body: Vec<u8> = (0..body_len)
        .map(|i| (i as u8).wrapping_mul(131) ^ (stream_id as u8))
        .collect();
    let mut header = FrameHeader::new(
        MsgType::Ping,
        Lane::Data,
        stream_id,
        u32::try_from(body_len).unwrap(),
    );
    header.flags = (stream_id % 2) as u8;
    let mut wire = BytesMut::new();
    InternodeCodec::with_format(u32::MAX, format)
        .encode(
            Frame {
                header,
                body: body.into(),
            },
            &mut wire,
        )
        .unwrap();
    wire.to_vec()
}

fn stream(format: WireFrameFormat, body_lens: &[usize]) -> Vec<u8> {
    body_lens
        .iter()
        .enumerate()
        .flat_map(|(i, len)| frame(format, i as u32 + 1, *len))
        .collect()
}

/// Decode `wire`, delivered in reads of `sizes`, with the buffered decoder
/// and with the unbuffered one; they must agree. Returns what was decoded.
fn assert_decodes_as_before(
    format: WireFrameFormat,
    wire: &[u8],
    sizes: &[usize],
    hold_frames: bool,
) -> Decoded {
    let (before, _) = decode_stream(
        UnbufferedCodec {
            max_frame_body_size: MAX_BODY,
            frame_format: format,
        },
        ScriptedReader::new(wire.to_vec(), sizes.to_vec()),
        hold_frames,
    );
    let (after, largest) = decode_stream(
        InternodeCodec::with_format(MAX_BODY, format),
        ScriptedReader::new(wire.to_vec(), sizes.to_vec()),
        hold_frames,
    );
    assert_eq!(after, before, "reads of {sizes:?}");
    assert!(
        largest <= read_buffer_bound(MAX_BODY),
        "read buffer reached {largest} bytes, reads of {sizes:?}"
    );
    after
}

/// A zero-length body, a small one and one of a few hundred bytes, cut in
/// two at every byte: inside each header, at each header's end, inside each
/// body and at each frame's end.
#[test]
fn every_split_decodes_as_before() {
    for format in [WireFrameFormat::Legacy, WireFrameFormat::CapnpEnvelope] {
        let wire = stream(format, &[0, 5, 300, 0, 1]);
        for cut in 1..wire.len() {
            let decoded = assert_decodes_as_before(format, &wire, &[cut, wire.len()], false);
            assert_eq!(decoded.frames.len(), 5, "cut at {cut}");
            assert_eq!(decoded.error, None, "cut at {cut}");
        }
    }
}

#[test]
fn one_byte_at_a_time_decodes_as_before() {
    for format in [WireFrameFormat::Legacy, WireFrameFormat::CapnpEnvelope] {
        let wire = stream(format, &[0, 5, 300, 0, 1]);
        let decoded = assert_decodes_as_before(format, &wire, &[1], true);
        assert_eq!(decoded.frames.len(), 5);
        assert_eq!(decoded.error, None);
    }
}

/// Frames of two and three chunks between small ones, in reads smaller and
/// larger than a chunk.
#[test]
fn a_frame_larger_than_a_chunk_decodes_as_before() {
    let lens = [10, 2 * READ_CHUNK + 7, 0, 3 * READ_CHUNK, 40];
    let wire = stream(WireFrameFormat::Legacy, &lens);
    for sizes in [
        vec![1000],
        vec![READ_CHUNK],
        vec![usize::MAX],
        vec![1, 70_000, 3],
    ] {
        for hold_frames in [false, true] {
            let decoded =
                assert_decodes_as_before(WireFrameFormat::Legacy, &wire, &sizes, hold_frames);
            let got: Vec<usize> = decoded.frames.iter().map(|(_, body)| body.len()).collect();
            assert_eq!(got, lens);
            assert_eq!(decoded.error, None);
        }
    }
}

/// A frame over the body limit fails with the same `FrameTooLarge`, at any
/// split of the stream, and the good frame after it is not decoded.
#[test]
fn an_oversized_frame_fails_as_before_and_ends_the_stream() {
    let mut wire = stream(WireFrameFormat::Legacy, &[20]);
    let good = wire.len();
    wire.extend(frame(WireFrameFormat::Legacy, 2, MAX_BODY as usize + 1));
    wire.truncate(good + HEADER_SIZE + 64);
    wire.extend(frame(WireFrameFormat::Legacy, 3, 20));
    let expected = NetErrorKind::FrameTooLarge {
        size: MAX_BODY + 1,
        max: MAX_BODY,
    }
    .to_string();
    for cut in 1..wire.len() {
        let decoded =
            assert_decodes_as_before(WireFrameFormat::Legacy, &wire, &[cut, wire.len()], false);
        assert_eq!(decoded.frames.len(), 1, "cut at {cut}");
        assert_eq!(decoded.error.as_deref(), Some(expected.as_str()));
    }
    // A body of exactly the limit is still accepted.
    let at_limit = stream(WireFrameFormat::Legacy, &[MAX_BODY as usize, 3]);
    let decoded = assert_decodes_as_before(WireFrameFormat::Legacy, &at_limit, &[50_000], false);
    assert_eq!(decoded.frames.len(), 2);
    assert_eq!(decoded.error, None);
}

#[test]
fn a_frame_of_the_wrong_format_fails_as_before_and_ends_the_stream() {
    let mut wire = stream(WireFrameFormat::Legacy, &[20, 0]);
    wire.extend(frame(WireFrameFormat::CapnpEnvelope, 3, 20));
    wire.extend(frame(WireFrameFormat::Legacy, 4, 20));
    for cut in 1..wire.len() {
        let decoded =
            assert_decodes_as_before(WireFrameFormat::Legacy, &wire, &[cut, wire.len()], false);
        assert_eq!(decoded.frames.len(), 2, "cut at {cut}");
        let error = decoded.error.expect("the stream must fail");
        assert!(
            error.contains("CapnProto envelope frame received on legacy connection"),
            "{error}"
        );
    }
}

/// A stream that ends inside a header or inside a body is an error, the same
/// one as before, after the complete frames before it.
#[test]
fn eof_inside_a_frame_fails_as_before() {
    let whole = stream(WireFrameFormat::Legacy, &[20, 300]);
    let first = HEADER_SIZE + 20;
    for end in [first + 1, first + HEADER_SIZE, first + HEADER_SIZE + 150] {
        let decoded = assert_decodes_as_before(WireFrameFormat::Legacy, &whole[..end], &[7], false);
        assert_eq!(decoded.frames.len(), 1, "stream of {end} bytes");
        let error = decoded.error.expect("a truncated frame is an error");
        assert!(error.contains("bytes remaining on stream"), "{error}");
    }
    // A stream that ends on a frame boundary ends cleanly.
    let decoded = assert_decodes_as_before(WireFrameFormat::Legacy, &whole, &[7], false);
    assert_eq!(decoded.frames.len(), 2);
    assert_eq!(decoded.error, None);
}

/// A complete frame already in the buffer is returned by the next poll with
/// no further read, even though the socket has nothing more to give.
#[test]
fn a_buffered_frame_is_returned_without_another_read() {
    let mut wire = stream(WireFrameFormat::Legacy, &[100, 100, 100]);
    // Half of a fourth frame follows; the stream then stays open and silent.
    wire.extend(&frame(WireFrameFormat::Legacy, 4, 100)[..HEADER_SIZE + 50]);
    let mut reader = ScriptedReader::new(wire, vec![usize::MAX]);
    reader.stays_open = true;
    let mut framed = FramedRead::new(reader, InternodeCodec::new(MAX_BODY));
    for stream_id in 1..=3u32 {
        let frame = framed
            .next()
            .now_or_never()
            .expect("a buffered frame must not wait for the socket")
            .unwrap()
            .unwrap();
        assert_eq!(frame.header.stream_id, stream_id);
        assert_eq!(framed.get_ref().reads, 1, "one read brought all three");
    }
    assert!(
        framed.next().now_or_never().is_none(),
        "the incomplete fourth frame waits for its bytes"
    );
}

/// The worst peers for memory: one that sends a byte per read, one that
/// sends frames at the limit, and one that sends a header for a frame at
/// the limit and then stalls. With every frame held alive the buffer can
/// never reuse an allocation.
#[test]
fn read_buffer_stays_within_its_bound() {
    let bound = read_buffer_bound(MAX_BODY);
    let limit = MAX_BODY as usize;
    let cases: [(&[usize], &[usize]); 4] = [
        (&[0, 9, 4000, 0, 70_000, 12], &[1]),
        (&[limit, limit, 3, limit], &[30_000]),
        (&[limit, 1, limit - 1, 0, limit], &[usize::MAX]),
        (&[5, limit, 5, limit], &[HEADER_SIZE, 1, 100_000]),
    ];
    for (lens, sizes) in cases {
        for hold_frames in [false, true] {
            let wire = stream(WireFrameFormat::Legacy, lens);
            let (decoded, largest) = decode_stream(
                InternodeCodec::new(MAX_BODY),
                ScriptedReader::new(wire, sizes.to_vec()),
                hold_frames,
            );
            assert_eq!(decoded.frames.len(), lens.len());
            assert!(
                largest <= bound,
                "{largest} > {bound}: {lens:?} in reads of {sizes:?}"
            );
        }
    }
    // A header that declares a body at the limit, and nothing after it.
    let mut stalled = frame(WireFrameFormat::Legacy, 1, limit);
    stalled.truncate(HEADER_SIZE);
    let mut reader = ScriptedReader::new(stalled, vec![usize::MAX]);
    reader.stays_open = true;
    let mut framed = FramedRead::new(reader, InternodeCodec::new(MAX_BODY));
    assert!(framed.next().now_or_never().is_none());
    assert!(framed.read_buffer().capacity() <= bound);
}

fn body_len() -> impl Strategy<Value = usize> {
    prop_oneof![
        4 => Just(0usize),
        8 => 1usize..64,
        6 => 64usize..9000,
        2 => (READ_CHUNK - 100)..(READ_CHUNK + 100),
        1 => READ_CHUNK..(MAX_BODY as usize + 1),
    ]
}

fn read_size() -> impl Strategy<Value = usize> {
    prop_oneof![
        3 => 1usize..8,
        3 => 8usize..HEADER_SIZE * 3,
        3 => 100usize..20_000,
        1 => 20_000usize..200_000,
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    /// Any batch of frames, in either format, delivered in reads of any
    /// sizes, with bodies dropped or held: the frames, their order and
    /// their bytes are those of the unbuffered decoder, and the buffer
    /// stays within its bound.
    #[test]
    fn any_stream_at_any_split_decodes_as_before(
        lens in proptest::collection::vec(body_len(), 1..24),
        sizes in proptest::collection::vec(read_size(), 1..40),
        capnp in any::<bool>(),
        hold_frames in any::<bool>(),
        truncate_by in 0usize..60,
    ) {
        let format = if capnp {
            WireFrameFormat::CapnpEnvelope
        } else {
            WireFrameFormat::Legacy
        };
        let mut wire = stream(format, &lens);
        // Half the cases also end the stream inside the last frame.
        if truncate_by % 2 == 1 {
            let keep = wire.len().saturating_sub(truncate_by);
            wire.truncate(keep);
        }
        let decoded = assert_decodes_as_before(format, &wire, &sizes, hold_frames);
        if truncate_by % 2 == 0 {
            prop_assert_eq!(decoded.frames.len(), lens.len());
            prop_assert_eq!(decoded.error, None);
        }
    }
}

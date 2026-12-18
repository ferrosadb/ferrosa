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

//! Module: Time the CQL frame reader over a loopback socket, one frame per write and 32 per write.
//! Correctness: Reports elapsed time per frame on one thread with no idle waits; it asserts only that every frame sent is decoded.
//! Last revised: 2026-12-10
//! Last changed: Add the loop bench for the read-buffer refill.
//!
//! Run: `cargo bench -p ferrosa-cql --bench read_buffering_bench`.
//!
//! Both ends run on one current-thread runtime, so the reader is never
//! parked waiting for another thread and elapsed time is CPU time unless the
//! process is preempted; the best of several rounds is reported for that
//! reason. Each frame's cost includes the peer's `write`, the `recv` calls
//! the reader makes, and the decode.

use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use ferrosa_cql::frame::{CqlCodec, CqlFrame, FrameHeader, Opcode, DEFAULT_MAX_FRAME_SIZE};
use futures::StreamExt;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::{Encoder, FramedRead};

const FRAMES: usize = 32 * 1024;
const ROUNDS: usize = 7;

fn wire(v5: bool, frames: usize, body_len: usize) -> Vec<u8> {
    let mut codec = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
    if v5 {
        codec.enable_v5_framing();
    }
    let mut out = BytesMut::new();
    for i in 0..frames {
        let body: Vec<u8> = (0..body_len).map(|b| (b as u8) ^ (i as u8)).collect();
        let frame = CqlFrame {
            header: FrameHeader {
                version: if v5 { 0x05 } else { 0x04 },
                flags: 0,
                stream_id: i as i16,
                opcode: Opcode::Query,
                length: body_len as u32,
            },
            body: Bytes::from(body),
        };
        codec.encode(frame, &mut out).expect("encode");
    }
    out.to_vec()
}

/// Write `per_write` frames in one socket write, decode them all, repeat
/// until `FRAMES` frames have gone through. Returns the elapsed time.
async fn round(v5: bool, per_write: usize, body_len: usize) -> Duration {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (dialed, accepted) = tokio::join!(TcpStream::connect(addr), listener.accept());
    let mut writer = dialed.expect("connect");
    let (accepted, _) = accepted.expect("accept");
    writer.set_nodelay(true).expect("nodelay");
    accepted.set_nodelay(true).expect("nodelay");
    let mut codec = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
    if v5 {
        codec.enable_v5_framing();
    }
    let mut reader = FramedRead::new(accepted, codec);
    let burst = wire(v5, per_write, body_len);

    let started = Instant::now();
    let mut decoded = 0usize;
    // Bounded: FRAMES / per_write writes.
    for _ in 0..FRAMES / per_write {
        writer.write_all(&burst).await.expect("write");
        for _ in 0..per_write {
            let frame = reader
                .next()
                .await
                .expect("the stream stays open")
                .expect("every frame decodes");
            assert_eq!(frame.body.len(), body_len);
            decoded += 1;
        }
    }
    let elapsed = started.elapsed();
    assert_eq!(decoded, FRAMES / per_write * per_write);
    elapsed
}

fn main() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    println!(
        "frames per write, body bytes, framing: best microseconds per frame of {ROUNDS} rounds"
    );
    for (v5, name) in [(false, "v4"), (true, "v5")] {
        for body_len in [128usize, 1024] {
            for per_write in [1usize, 32] {
                let mut best = Duration::MAX;
                for _ in 0..ROUNDS {
                    best = best.min(runtime.block_on(round(v5, per_write, body_len)));
                }
                let frames = (FRAMES / per_write * per_write) as f64;
                println!(
                    "K={per_write:<2} body={body_len:<4} {name}: {:.3} us/frame",
                    best.as_secs_f64() * 1e6 / frames
                );
            }
        }
    }
}

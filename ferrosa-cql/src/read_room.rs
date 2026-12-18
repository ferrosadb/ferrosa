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

//! Module: Keep room in a connection's read buffer so a frame costs one socket read.
//! Correctness: Only the buffer's spare capacity changes, and only when no complete frame is buffered; no byte that is decoded changes and no frame waits.
//! Last revised: 2026-12-10
//! Last changed: Add the read-room refill used by the CQL frame decoder.

use bytes::BytesMut;

/// Room the read buffer is refilled to when it runs short.
///
/// `Framed` reads into whatever room the buffer has left and tops it up to
/// one byte only. Each decoded frame takes its bytes out of that room, so
/// without a refill the room shrinks to nothing: reads get short, a frame is
/// split across two reads, and a read that fills its room is followed by one
/// that finds the socket empty.
///
/// 32 KiB holds a pipelined burst of about a hundred small requests. It is
/// smaller than the internode chunk because a node holds far more client
/// connections than peer connections, and each one that has decoded a frame
/// keeps a chunk.
///
/// Memory: the buffer holds at most one incomplete frame plus the bytes read
/// ahead of it, and `BytesMut` may double an allocation it owns alone when it
/// grows it. A connection's read buffer therefore never exceeds
/// `4 * F + 2 * READ_CHUNK` bytes, where `F` is the largest frame the
/// connection's limits admit on the wire (`read_buffering_tests`).
pub(crate) const READ_CHUNK: usize = 32 * 1024;

/// Least room a socket read is offered once the decoder has run on a
/// connection. Below this the buffer is refilled to [`READ_CHUNK`].
pub(crate) const MIN_READ_ROOM: usize = READ_CHUNK / 4;

/// Give the next socket read room for the `frame_remainder` bytes the
/// current frame still needs, and never less than [`MIN_READ_ROOM`].
///
/// The decoder calls this only when no complete frame is buffered, so it
/// never delays one. A refill can move the buffered bytes, so it is skipped
/// while more than a chunk of a large frame is buffered; that frame's own
/// reservation, made when its header arrived, already covers it.
pub(crate) fn reserve_read_room(src: &mut BytesMut, frame_remainder: usize) {
    let tunables = crate::tunables::cql_tunables();
    let (read_chunk, min_read_room) = (tunables.read_chunk, tunables.min_read_room);
    let room = src.capacity() - src.len();
    let short_of_frame = room < frame_remainder;
    let short_of_chunk = room < min_read_room && src.len() <= read_chunk;
    if short_of_frame || short_of_chunk {
        src.reserve(
            frame_remainder
                .saturating_add(min_read_room)
                .max(read_chunk),
        );
    }
    debug_assert!(src.capacity() - src.len() >= frame_remainder);
}

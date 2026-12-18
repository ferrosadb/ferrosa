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

//! CQL native protocol v5 frame encoding and decoding.
//!
//! Each frame has a 9-byte header (version, flags, stream ID, opcode,
//! length) followed by a body of `length` bytes.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio_util::codec::{Decoder, Encoder};

use crate::error::CqlError;

/// CQL native protocol v5 version byte for requests.
pub const VERSION_REQUEST: u8 = 0x05;
/// CQL native protocol v4 version byte for responses.
/// Most Rust drivers (cdrs-tokio, scylla-rust-driver) negotiate v4.
pub const VERSION_RESPONSE: u8 = 0x84;
/// Size of the frame header in bytes.
pub const HEADER_SIZE: usize = 9;
/// Default maximum frame body size: 256 MiB.
pub const DEFAULT_MAX_FRAME_SIZE: u32 = 256 * 1024 * 1024;

/// Custom flag indicating a streaming SUBSCRIBE response frame.
/// Uses bit 4 (0x10) which is unused in the CQL v5 spec.
pub const STREAMING_FLAG: u8 = 0x10;

/// CQL v5 frame flag: body is compressed.
pub const COMPRESSION_FLAG: u8 = 0x01;

/// Supported compression algorithms.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    Lz4,
    Snappy,
}

impl Compression {
    /// Algorithm name as used in CQL protocol negotiation.
    pub fn protocol_name(&self) -> &'static str {
        match self {
            Compression::Lz4 => "lz4",
            Compression::Snappy => "snappy",
        }
    }

    /// Parse from protocol name (case-insensitive).
    pub fn from_protocol_name(name: &str) -> Option<Self> {
        match name.to_lowercase().as_str() {
            "lz4" => Some(Compression::Lz4),
            "snappy" => Some(Compression::Snappy),
            _ => None,
        }
    }
}

/// CQL protocol opcodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Opcode {
    Error = 0x00,
    Startup = 0x01,
    Ready = 0x02,
    Authenticate = 0x03,
    // 0x04 = CREDENTIALS, deprecated since v2
    Options = 0x05,
    Supported = 0x06,
    Query = 0x07,
    Result = 0x08,
    Prepare = 0x09,
    Execute = 0x0A,
    Register = 0x0B,
    Event = 0x0C,
    Batch = 0x0D,
    AuthChallenge = 0x0E,
    AuthResponse = 0x0F,
    AuthSuccess = 0x10,
}

impl TryFrom<u8> for Opcode {
    type Error = CqlError;

    fn try_from(value: u8) -> std::result::Result<Self, CqlError> {
        match value {
            0x00 => Ok(Self::Error),
            0x01 => Ok(Self::Startup),
            0x02 => Ok(Self::Ready),
            0x03 => Ok(Self::Authenticate),
            0x05 => Ok(Self::Options),
            0x06 => Ok(Self::Supported),
            0x07 => Ok(Self::Query),
            0x08 => Ok(Self::Result),
            0x09 => Ok(Self::Prepare),
            0x0A => Ok(Self::Execute),
            0x0B => Ok(Self::Register),
            0x0C => Ok(Self::Event),
            0x0D => Ok(Self::Batch),
            0x0E => Ok(Self::AuthChallenge),
            0x0F => Ok(Self::AuthResponse),
            0x10 => Ok(Self::AuthSuccess),
            _ => Err(CqlError::Protocol(format!("unknown opcode: 0x{value:02X}"))),
        }
    }
}

/// A parsed CQL frame header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrameHeader {
    pub version: u8,
    pub flags: u8,
    pub stream_id: i16,
    pub opcode: Opcode,
    pub length: u32,
}

impl FrameHeader {
    /// Encode this header into `buf`. Appends exactly 9 bytes.
    pub fn encode(&self, buf: &mut BytesMut) {
        buf.put_u8(self.version);
        buf.put_u8(self.flags);
        buf.put_i16(self.stream_id);
        buf.put_u8(self.opcode as u8);
        buf.put_u32(self.length);
    }

    /// Create a response header with the STREAMING flag set.
    ///
    /// Used for SUBSCRIBE response frames that deliver continuous
    /// streaming results to the client.
    pub fn streaming_response(stream_id: i16, opcode: Opcode) -> Self {
        Self {
            version: VERSION_RESPONSE,
            flags: STREAMING_FLAG,
            stream_id,
            opcode,
            length: 0, // set when body is encoded
        }
    }

    /// Decode a header from the first 9 bytes of `buf`.
    ///
    /// CQL v4 and below use a 9-byte fixed header:
    ///   version(1) + flags(1) + stream(2) + opcode(1) + length(4)
    ///
    /// CQL v5 changed the envelope format (different framing structure).
    /// If we detect a v5 request, we return a `ProtocolVersionMismatch`
    /// error so the connection handler can reply with an ERROR frame
    /// using v4, causing the driver to fall back.
    pub fn decode(buf: &[u8]) -> std::result::Result<Self, CqlError> {
        if buf.len() < HEADER_SIZE {
            return Err(CqlError::Protocol(format!(
                "header too short: {} bytes",
                buf.len()
            )));
        }

        let mut cursor = &buf[..HEADER_SIZE];
        let version = cursor.get_u8();
        let flags = cursor.get_u8();
        let stream_id = cursor.get_i16();
        let opcode = Opcode::try_from(cursor.get_u8())?;
        let length = cursor.get_u32();
        Ok(Self {
            version,
            flags,
            stream_id,
            opcode,
            length,
        })
    }
}

/// A complete CQL frame: header + body.
#[derive(Debug, Clone)]
pub struct CqlFrame {
    pub header: FrameHeader,
    pub body: Bytes,
}

/// CQL v5 frame header size (uncompressed): 3 bytes header + 3 bytes CRC24.
pub const V5_FRAME_HEADER_SIZE: usize = 6;
/// Uncompressed v5 segment header width: payload length (17) + flag (1).
pub const V5_UNCOMPRESSED_HEADER_SIZE: usize = 3;
/// Compressed v5 segment header width: payload length (17) + uncompressed
/// length (17) + flag (1), which spills into a fifth byte.
///
/// This width is decided by the NEGOTIATION, not per frame: once compression is
/// on, every frame carries the extra field even when its own payload was not
/// worth compressing (those set the uncompressed length to 0).
pub const V5_COMPRESSED_HEADER_SIZE: usize = 5;
/// Width of the CRC24 that follows a segment header.
const V5_CRC24_SIZE: usize = 3;
/// CQL v5 CRC32 trailer size.
pub const V5_CRC32_SIZE: usize = 4;
/// Maximum payload in a single v5 frame: 2^17 - 1 = 131,071 bytes.
pub const V5_MAX_PAYLOAD: usize = (1 << 17) - 1;

/// Tokio codec for CQL frame encoding/decoding.
///
/// Supports both v4 (unframed 9-byte envelope headers) and v5 (framed
/// with 6-byte LE headers + CRC24/CRC32 integrity checks). The codec
/// starts in unframed mode and switches to v5 framed mode after the
/// STARTUP/READY handshake completes on a v5 connection.
pub struct CqlCodec {
    max_frame_size: u32,
    compression: Option<Compression>,
    /// When true, incoming/outgoing data uses v5 frame format (6-byte LE
    /// header + CRC24 + payload + CRC32). Set by the connection handler
    /// after STARTUP succeeds on a v5 connection.
    v5_framed: bool,
    /// Buffer for reassembling segmented v5 messages (isSelfContained=0).
    v5_segment_buf: BytesMut,
    /// Pending envelopes extracted from a multi-envelope v5 frame.
    /// The v5 spec allows multiple 9-byte envelopes in a single
    /// self-contained frame payload. We parse them all and queue them
    /// here so the Decoder returns one at a time.
    pending_envelopes: std::collections::VecDeque<CqlFrame>,
    /// Reused envelope buffer for compressed v5 encode: the compressor needs
    /// the 9-byte envelope header and the body contiguous. Keeping it here
    /// spares every response an allocation.
    v5_envelope_scratch: BytesMut,
    /// Reused buffer that LZ4-compressed v5 segments decompress into. Each
    /// body is split off it, so it reclaims its storage once that body drops.
    v5_decompress_buf: BytesMut,
}

impl CqlCodec {
    pub fn new(max_frame_size: u32) -> Self {
        Self {
            max_frame_size,
            compression: None,
            v5_framed: false,
            v5_segment_buf: BytesMut::new(),
            pending_envelopes: std::collections::VecDeque::new(),
            v5_envelope_scratch: BytesMut::new(),
            v5_decompress_buf: BytesMut::new(),
        }
    }

    /// Set the compression algorithm after negotiation.
    ///
    /// Once set, all encoded frames will have their body compressed and the
    /// COMPRESSION_FLAG set (unless compression increases size), and all
    /// received frames with COMPRESSION_FLAG set will be decompressed.
    pub fn set_compression(&mut self, compression: Compression) {
        self.compression = Some(compression);
    }

    /// Switch to v5 framed mode. Called by the connection handler after
    /// the STARTUP/READY exchange completes on a v5 connection.
    pub fn enable_v5_framing(&mut self) {
        self.v5_framed = true;
    }

    /// Whether v5 framing is active.
    pub fn is_v5_framed(&self) -> bool {
        self.v5_framed
    }
}

impl CqlCodec {
    /// Decode a v4-style unframed envelope (9-byte BE header + body).
    /// Also used for v5 pre-STARTUP messages.
    fn decode_v4_envelope(
        &mut self,
        src: &mut BytesMut,
    ) -> std::result::Result<Option<CqlFrame>, CqlError> {
        if src.len() < HEADER_SIZE {
            crate::read_room::reserve_read_room(src, HEADER_SIZE - src.len());
            return Ok(None);
        }
        let header = FrameHeader::decode(&src[..HEADER_SIZE])?;
        if header.length > self.max_frame_size {
            return Err(CqlError::Protocol(format!(
                "frame body too large: {} bytes (max {})",
                header.length, self.max_frame_size
            )));
        }
        let total = HEADER_SIZE + header.length as usize;
        if src.len() < total {
            crate::read_room::reserve_read_room(src, total - src.len());
            return Ok(None);
        }
        src.advance(HEADER_SIZE);
        let body_bytes = src.split_to(header.length as usize).freeze();

        let body = if header.flags & COMPRESSION_FLAG != 0 {
            match self.compression {
                Some(Compression::Lz4) => Bytes::from(decompress_lz4(&body_bytes)?),
                Some(Compression::Snappy) => Bytes::from(decompress_snappy(&body_bytes)?),
                None => {
                    return Err(CqlError::Protocol(
                        "received compressed frame but no compression negotiated".into(),
                    ));
                }
            }
        } else {
            body_bytes
        };

        Ok(Some(CqlFrame { header, body }))
    }

    /// Decode a v5 framed message.
    ///
    /// v5 frame format (uncompressed):
    ///   Bytes 0-2: payload_length(17 bits) | isSelfContained(1 bit) | padding(6 bits) — LE
    ///   Bytes 3-5: CRC24 of bytes 0-2 — LE
    ///   Bytes 6..6+payload_length: payload (one or more 9-byte envelopes)
    ///   Last 4 bytes: CRC32 of payload — LE
    fn decode_v5_frame(
        &mut self,
        src: &mut BytesMut,
    ) -> std::result::Result<Option<CqlFrame>, CqlError> {
        // One segment per pass. A slice that leaves a split message incomplete
        // goes round for the next buffered segment instead of returning.
        loop {
            // A compressed v5 connection uses a FIVE-byte header carrying the
            // uncompressed length alongside the payload length; an uncompressed one
            // uses THREE. The width is a property of the negotiation, not of the
            // individual frame, so it must be read from the codec -- reading three
            // bytes off a compressed stream lands the CRC24 check on the wrong
            // bytes and every frame fails.
            let compressed_framing = self.compression.is_some();
            let header_len = if compressed_framing {
                V5_COMPRESSED_HEADER_SIZE
            } else {
                V5_UNCOMPRESSED_HEADER_SIZE
            };

            if src.len() < header_len + V5_CRC24_SIZE {
                crate::read_room::reserve_read_room(src, header_len + V5_CRC24_SIZE - src.len());
                return Ok(None);
            }

            // Header fields are little-endian across `header_len` bytes.
            let mut header_bits: u64 = 0;
            for (i, &byte) in src[..header_len].iter().enumerate() {
                header_bits |= (byte as u64) << (8 * i);
            }

            let payload_len = (header_bits & 0x1FFFF) as usize; // bits 0-16
            let (uncompressed_len, is_self_contained) = if compressed_framing {
                // bits 17-33: uncompressed length (0 = this frame is not compressed)
                let uncompressed = ((header_bits >> 17) & 0x1FFFF) as usize;
                (uncompressed, (header_bits >> 34) & 1 == 1) // bit 34: flag
            } else {
                (0, (header_bits >> 17) & 1 == 1) // bit 17: flag
            };

            // Verify CRC24 over the whole header, whose width depends on framing.
            let crc24_end = header_len + V5_CRC24_SIZE;
            let expected_crc24 =
                u32::from_le_bytes([src[header_len], src[header_len + 1], src[header_len + 2], 0]);
            let actual_crc24 = crc24(&src[..header_len]);
            if expected_crc24 != actual_crc24 {
                return Err(CqlError::Protocol(format!(
                    "v5 frame header CRC24 mismatch: expected 0x{expected_crc24:06X}, \
                     got 0x{actual_crc24:06X}"
                )));
            }

            let total = crc24_end + payload_len + V5_CRC32_SIZE;
            if src.len() < total {
                crate::read_room::reserve_read_room(src, total - src.len());
                return Ok(None);
            }

            // Verify CRC32 of the encoded (possibly compressed) payload.
            let payload_start = crc24_end;
            let payload_end = payload_start + payload_len;
            let crc32_start = payload_end;
            let expected_crc32 = u32::from_le_bytes([
                src[crc32_start],
                src[crc32_start + 1],
                src[crc32_start + 2],
                src[crc32_start + 3],
            ]);
            let actual_crc32 = crc32_ieee_v5(&src[payload_start..payload_end]);
            if expected_crc32 != actual_crc32 {
                return Err(CqlError::Protocol(format!(
                    "v5 frame payload CRC32 mismatch: expected 0x{expected_crc32:08X}, \
                     got 0x{actual_crc32:08X}"
                )));
            }

            // Extract payload. In compressed framing the length prefix lives in the
            // header, so the v4-style helpers need it prepended back.
            src.advance(crc24_end);
            let wire_payload = src.split_to(payload_len).freeze();
            src.advance(V5_CRC32_SIZE); // skip CRC32

            let payload = if uncompressed_len > 0 && self.compression == Some(Compression::Lz4) {
                // Decompress straight into the codec's reused body buffer, as
                // the read buffer serves an uncompressed body: no copy of the
                // compressed block behind a length prefix, and no allocation
                // once the previous body has been dropped (t_8cac6a73).
                let plain = &mut self.v5_decompress_buf;
                plain.clear();
                plain.reserve(uncompressed_len);
                plain.resize(uncompressed_len, 0);
                let written = lz4_flex::block::decompress_into(&wire_payload, &mut plain[..])
                    .map_err(|e| CqlError::Protocol(format!("v5 frame LZ4: {e}")))?;
                if written != uncompressed_len {
                    return Err(CqlError::Protocol(format!(
                        "v5 frame decompressed to {written} bytes, header declared \
                         {uncompressed_len}"
                    )));
                }
                plain.split().freeze()
            } else if uncompressed_len > 0 {
                let compression = self
                    .compression
                    .expect("uncompressed_len implies negotiation");
                let mut prefixed = Vec::with_capacity(4 + wire_payload.len());
                prefixed.extend_from_slice(&(uncompressed_len as u32).to_be_bytes());
                prefixed.extend_from_slice(&wire_payload);
                let plain = match compression {
                    Compression::Lz4 => decompress_lz4(&prefixed)?,
                    Compression::Snappy => {
                        return Err(CqlError::Protocol(
                            "compressed v5 segment on a Snappy connection: native protocol \
                             v5 defines only LZ4 segment compression"
                                .into(),
                        ));
                    }
                };
                if plain.len() != uncompressed_len {
                    return Err(CqlError::Protocol(format!(
                        "v5 frame decompressed to {} bytes, header declared {uncompressed_len}",
                        plain.len()
                    )));
                }
                Bytes::from(plain)
            } else {
                wire_payload
            };

            if !is_self_contained {
                // Slice of a large envelope. Per the v5 spec EVERY slice carries
                // isSelfContained=0 — there is no self-contained terminator — so
                // completion is determined by the envelope's own length field.
                // Waiting for a self-contained frame here would buffer forever
                // against any spec-compliant sender (the DataStax Java driver
                // included).
                self.v5_segment_buf.extend_from_slice(&payload);

                // Not complete yet: the next slice may already be buffered. Returning
                // `Ok(None)` here would strand it — `Framed` calls `decode` again only
                // after another socket read, and a client that wrote the whole message
                // at once sends nothing more, so the request would never run. Go round
                // for the next segment; `Ok(None)` comes only from the checks above
                // that find the buffer short (`decode_new_progress` in
                // `specs/lean4/Ferrosa/Cql/V5Framing.lean`).
                let Some(target) = v5_reassembly_target(&self.v5_segment_buf) else {
                    continue; // envelope header not yet complete
                };
                if self.v5_segment_buf.len() < target {
                    continue; // more slices to come
                }
                if self.v5_segment_buf.len() > target {
                    // Slices must reassemble to exactly one envelope. Anything
                    // else means the peer framed the stream in a way we cannot
                    // interpret; guessing would silently corrupt the response.
                    return Err(CqlError::Protocol(format!(
                        "v5 segmented envelope overran its declared length: \
                         accumulated {} bytes, envelope declares {target}",
                        self.v5_segment_buf.len()
                    )));
                }
                let envelope_data = self.v5_segment_buf.split().freeze();
                return self.emit_envelopes(envelope_data);
            }

            // Self-contained frame. It may still be the tail of an accumulation
            // from a peer that terminates with a self-contained slice; combining
            // preserves that behavior.
            let envelope_data = if self.v5_segment_buf.is_empty() {
                payload
            } else {
                self.v5_segment_buf.extend_from_slice(&payload);
                self.v5_segment_buf.split().freeze()
            };

            return self.emit_envelopes(envelope_data);
        }
    }

    /// Parse every envelope out of a fully reassembled payload, return the
    /// first, and queue the rest.
    ///
    /// The v5 spec allows pipelining multiple envelopes in a single
    /// self-contained frame. The DataStax Java driver does this (e.g. sending
    /// SELECT system.local and SELECT system.peers_v2 together).
    ///
    /// Compression is NOT applied here. In v5 it lives in the segment framing
    /// and is negotiated for the lifetime of the connection
    /// (native_protocol_v5.spec §2.3.2); the envelope's `COMPRESSION_FLAG` bit
    /// is "deprecated and ignored" (§2.4.1.2). `decode_v5_frame` has already
    /// decompressed the segment before we are called, so the bodies here are
    /// plaintext however the envelope's flag reads.
    ///
    /// Honouring that flag would decompress plaintext a second time. It is not
    /// a theoretical branch: the DataStax Java driver still sets 0x01 on every
    /// non-STARTUP/OPTIONS envelope at v5, so its requests always take it — the
    /// first four bytes of a QUERY body (its query-string length) were read as
    /// an uncompressed-length prefix and LZ4 failed with "the offset to copy is
    /// not contained in the decompressed buffer", closing the connection
    /// mid-setup (issue #664).
    fn emit_envelopes(
        &mut self,
        envelope_data: Bytes,
    ) -> std::result::Result<Option<CqlFrame>, CqlError> {
        let mut offset = 0;
        let mut frames = Vec::new();
        while offset + HEADER_SIZE <= envelope_data.len() {
            let header = FrameHeader::decode(&envelope_data[offset..offset + HEADER_SIZE])?;
            let body_end = offset + HEADER_SIZE + header.length as usize;
            if body_end > envelope_data.len() {
                return Err(CqlError::Protocol(format!(
                    "v5 envelope body extends past payload: offset={offset}, body_end={body_end}, \
                     payload_len={}",
                    envelope_data.len()
                )));
            }
            let body = envelope_data.slice(offset + HEADER_SIZE..body_end);

            frames.push(CqlFrame { header, body });
            offset = body_end;
        }

        if frames.is_empty() {
            return Err(CqlError::Protocol(
                "v5 frame payload too short for envelope header".into(),
            ));
        }

        // Queue all but the first; return the first immediately.
        let mut iter = frames.into_iter();
        let first = iter.next().expect("frames is non-empty (checked above)");
        for f in iter {
            self.pending_envelopes.push_back(f);
        }
        Ok(Some(first))
    }
}

impl Decoder for CqlCodec {
    type Item = CqlFrame;
    type Error = CqlError;

    fn decode(
        &mut self,
        src: &mut BytesMut,
    ) -> std::result::Result<Option<Self::Item>, Self::Error> {
        // Return any pending envelopes from a previously-decoded multi-envelope v5 frame.
        if let Some(frame) = self.pending_envelopes.pop_front() {
            return Ok(Some(frame));
        }

        // Valid request versions we accept: 0x03 (v3), 0x04 (v4), 0x05 (v5).
        // Anything higher is rejected with a protocol-version error.
        if src.len() >= HEADER_SIZE && !self.v5_framed {
            let version_byte = src[0];
            if (0x06..=0x7F).contains(&version_byte) {
                src.clear();
                return Err(CqlError::from(
                    crate::error::CqlErrorKind::ProtocolVersionMismatch {
                        requested: version_byte,
                        supported: 0x05,
                    },
                ));
            }
        }

        if self.v5_framed {
            self.decode_v5_frame(src)
        } else {
            self.decode_v4_envelope(src)
        }
    }

    /// Override default `decode_eof` to silently discard partial frames.
    fn decode_eof(
        &mut self,
        buf: &mut BytesMut,
    ) -> std::result::Result<Option<Self::Item>, Self::Error> {
        match self.decode(buf)? {
            Some(frame) => Ok(Some(frame)),
            None => {
                buf.clear();
                Ok(None)
            }
        }
    }
}

impl Encoder<CqlFrame> for CqlCodec {
    type Error = CqlError;

    fn encode(
        &mut self,
        item: CqlFrame,
        dst: &mut BytesMut,
    ) -> std::result::Result<(), Self::Error> {
        let mut header = item.header;
        let original_body_len = item.body.len();
        let error_info = if header.opcode == Opcode::Error {
            parse_error_body_for_log(&item.body)
        } else {
            None
        };

        // A v5 connection that negotiated compression uses the WIDE segment
        // header on every frame, so this path has to cover ERROR frames too --
        // they are sent uncompressed (uncompressed length 0) rather than in the
        // narrow format, which the peer would misread.
        if self.v5_framed && self.compression.is_some() {
            header.length = item.body.len() as u32;
            // ERROR frames stay uncompressed: drivers routinely decode them on
            // connections that are already degraded, and a compression failure
            // there would hide the real error.
            let compress_this = header.opcode != Opcode::Error;
            log_encoded_error_frame(
                &header,
                original_body_len,
                original_body_len,
                if compress_this {
                    self.compression
                } else {
                    None
                },
                error_info.as_ref(),
            );
            encode_v5_message_compressed_with(
                &header,
                &item.body,
                if compress_this {
                    self.compression
                } else {
                    None
                },
                &mut self.v5_envelope_scratch,
                dst,
            );
            return Ok(());
        }

        if header.opcode == Opcode::Error {
            // Keep ERROR frames uncompressed. Drivers often enter error decode
            // paths while connections are already degraded; making these small
            // frames plain avoids compounding backpressure failures with a
            // compression/framing decode failure.
            header.flags &= !COMPRESSION_FLAG;
        } else if let Some(compression) = self.compression {
            let compressed = match compression {
                Compression::Lz4 => compress_lz4(&item.body),
                Compression::Snappy => compress_snappy(&item.body)?,
            };
            if compressed.len() < item.body.len() {
                header.length = compressed.len() as u32;
                header.flags |= COMPRESSION_FLAG;
                log_encoded_error_frame(
                    &header,
                    original_body_len,
                    compressed.len(),
                    Some(compression),
                    error_info.as_ref(),
                );
                if self.v5_framed {
                    encode_v5_frame(&header, &compressed, dst);
                } else {
                    dst.reserve(HEADER_SIZE + compressed.len());
                    header.encode(dst);
                    dst.put_slice(&compressed);
                }
                return Ok(());
            }
            header.flags &= !COMPRESSION_FLAG;
        } else {
            header.flags &= !COMPRESSION_FLAG;
        }

        header.length = item.body.len() as u32;
        log_encoded_error_frame(
            &header,
            original_body_len,
            item.body.len(),
            None,
            error_info.as_ref(),
        );
        if self.v5_framed {
            // v5: wrap envelope in a frame with CRC24/CRC32.
            encode_v5_frame(&header, &item.body, dst);
        } else {
            // v4 / pre-STARTUP: raw 9-byte envelope header + body.
            dst.reserve(HEADER_SIZE + item.body.len());
            header.encode(dst);
            dst.put_slice(&item.body);
        }
        Ok(())
    }
}

struct ErrorBodyLogInfo {
    code: u32,
    message_len: usize,
    extra_len: usize,
    body_len: usize,
    prefix: String,
}

fn parse_error_body_for_log(body: &[u8]) -> Option<ErrorBodyLogInfo> {
    if body.len() < 6 {
        return Some(ErrorBodyLogInfo {
            code: 0,
            message_len: 0,
            extra_len: 0,
            body_len: body.len(),
            prefix: body_prefix_hex(body, 64),
        });
    }
    let code = u32::from_be_bytes([body[0], body[1], body[2], body[3]]);
    let message_len = u16::from_be_bytes([body[4], body[5]]) as usize;
    let extra_len = body.len().saturating_sub(6 + message_len);
    Some(ErrorBodyLogInfo {
        code,
        message_len,
        extra_len,
        body_len: body.len(),
        prefix: body_prefix_hex(body, 64),
    })
}

fn error_extra_min_len(error_code: u32) -> Option<usize> {
    match error_code {
        0x1000 => Some(10),
        0x1100 => Some(12),
        0x1200 => Some(11),
        _ => None,
    }
}

fn body_prefix_hex(body: &[u8], max: usize) -> String {
    let mut out = String::with_capacity(max.saturating_mul(2));
    for byte in body.iter().take(max) {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

fn log_encoded_error_frame(
    header: &FrameHeader,
    original_body_len: usize,
    wire_body_len: usize,
    compression: Option<Compression>,
    info: Option<&ErrorBodyLogInfo>,
) {
    let Some(info) = info else {
        return;
    };
    let expected_extra_min = error_extra_min_len(info.code);
    let malformed = expected_extra_min.is_some_and(|min| info.extra_len < min);
    let compression_name = compression.map(|c| c.protocol_name()).unwrap_or("none");
    if malformed {
        tracing::warn!(
            cql.codec.error.code = format_args!("0x{:04x}", info.code),
            cql.codec.error.body_len = info.body_len,
            cql.codec.error.message_len = info.message_len,
            cql.codec.error.extra_len = info.extra_len,
            cql.codec.error.expected_extra_min = expected_extra_min.unwrap_or_default(),
            cql.codec.error.body_prefix = %info.prefix,
            cql.codec.stream_id = header.stream_id,
            cql.codec.response_version = header.version,
            cql.codec.flags = header.flags,
            cql.codec.original_body_len = original_body_len,
            cql.codec.wire_body_len = wire_body_len,
            cql.codec.compression = compression_name,
            "malformed CQL ERROR response body at codec encode"
        );
    } else {
        tracing::debug!(
            cql.codec.error.code = format_args!("0x{:04x}", info.code),
            cql.codec.error.body_len = info.body_len,
            cql.codec.error.message_len = info.message_len,
            cql.codec.error.extra_len = info.extra_len,
            cql.codec.stream_id = header.stream_id,
            cql.codec.response_version = header.version,
            cql.codec.flags = header.flags,
            cql.codec.original_body_len = original_body_len,
            cql.codec.wire_body_len = wire_body_len,
            cql.codec.compression = compression_name,
            "encoding CQL ERROR response"
        );
    }
}

// ── Compression helpers ─────────────────────────────────────────────────

/// Compress data using LZ4 with CQL v5 framing.
///
/// CQL v5 LZ4 format: 4-byte big-endian uncompressed length, then raw LZ4 block.
fn compress_lz4(data: &[u8]) -> Vec<u8> {
    let compressed = lz4_flex::compress(data);
    let mut out = Vec::with_capacity(4 + compressed.len());
    out.extend_from_slice(&(data.len() as u32).to_be_bytes());
    out.extend_from_slice(&compressed);
    out
}

/// Decompress LZ4 data with CQL v5 framing.
fn decompress_lz4(data: &[u8]) -> Result<Vec<u8>, std::io::Error> {
    if data.len() < 4 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "LZ4 frame too short",
        ));
    }
    let uncompressed_len = u32::from_be_bytes([data[0], data[1], data[2], data[3]]) as usize;
    if uncompressed_len == 0 {
        return Ok(Vec::new());
    }
    lz4_flex::decompress(&data[4..], uncompressed_len)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, format!("LZ4: {e}")))
}

/// Compress data using Snappy (raw format, no framing).
///
/// An encode error is returned, never replaced by the input: uncompressed
/// bytes sent under the compression flag would be undecodable by the peer.
fn compress_snappy(data: &[u8]) -> Result<Vec<u8>, std::io::Error> {
    let mut encoder = snap::raw::Encoder::new();
    encoder.compress_vec(data).map_err(|e| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("Snappy compression failed: {e}"),
        )
    })
}

/// Decompress Snappy data.
fn decompress_snappy(data: &[u8]) -> Result<Vec<u8>, std::io::Error> {
    let mut decoder = snap::raw::Decoder::new();
    decoder.decompress_vec(data).map_err(|e| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("Snappy decompression failed: {e}"),
        )
    })
}

// ── CQL v5 CRC functions ────────────────────────────────────────────────

/// CRC24 used by CQL v5 frame headers.
///
/// Matches Cassandra's `org.apache.cassandra.utils.Crc.crc24()`:
/// - Initial value: `CRC24_INIT = 0x875060`
/// - Polynomial:    `CRC24_POLY = 0x1974F0B`
///
/// Public CRC24 for test use.
pub fn crc24_public(data: &[u8]) -> u32 {
    crc24(data)
}

/// Public CRC32 for test use.
pub fn crc32_public(data: &[u8]) -> u32 {
    crc32_castagnoli(data)
}

/// CRC24 initial value (matches Cassandra `CRC24_INIT`).
const CRC24_INIT: u32 = 0x87_5060;
/// CRC24 polynomial (matches Cassandra `CRC24_POLY`).
const CRC24_POLY: u32 = 0x197_4F0B;

fn crc24(data: &[u8]) -> u32 {
    let mut crc: u32 = CRC24_INIT;
    for &byte in data {
        crc ^= (byte as u32) << 16;
        for _ in 0..8 {
            crc <<= 1;
            if crc & 0x100_0000 != 0 {
                crc ^= CRC24_POLY;
            }
        }
    }
    crc & 0xFF_FFFF
}

/// CRC32-C (Castagnoli) used by CQL v5 frame payload checksums.
fn crc32_castagnoli(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &byte in data {
        crc ^= byte as u32;
        for _ in 0..8 {
            if crc & 1 != 0 {
                crc = (crc >> 1) ^ 0x82F6_3B78; // Castagnoli polynomial (reflected)
            } else {
                crc >>= 1;
            }
        }
    }
    crc ^ 0xFFFF_FFFF
}

/// CRC32-IEEE used by CQL v5 frame payload checksums.
///
/// The DataStax Java driver/native-protocol library seeds the standard
/// `java.util.zip.CRC32` with four magic bytes before updating it with the
/// payload. The same seed must be used on encode and decode for v5 frames to
/// interop.
fn crc32_ieee_v5(data: &[u8]) -> u32 {
    const CRC32_INIT: u32 = 0xFFFF_FFFF;
    const CRC32_POLY: u32 = 0xEDB8_8320; // reflected IEEE polynomial
    const MAGIC: &[u8] = &[0xFA, 0x2D, 0x55, 0xCA];

    let mut crc = CRC32_INIT;
    for &byte in MAGIC.iter().chain(data.iter()) {
        crc ^= byte as u32;
        for _ in 0..8 {
            if crc & 1 != 0 {
                crc = (crc >> 1) ^ CRC32_POLY;
            } else {
                crc >>= 1;
            }
        }
    }
    crc ^ CRC32_INIT
}

/// Total bytes the accumulated segment buffer must reach to hold one complete
/// envelope, or `None` while the 9-byte envelope header is still incomplete.
///
/// A multi-frame v5 envelope has no terminating marker — the receiver learns
/// the total from the envelope header's own length field, exactly as the
/// DataStax Java driver does (`header_size + decodeBodySize(slice)`).
fn v5_reassembly_target(buf: &[u8]) -> Option<usize> {
    if buf.len() < HEADER_SIZE {
        return None;
    }
    // Envelope header layout: version(1) flags(1) stream(2) opcode(1) length(4, BE).
    let body_len = u32::from_be_bytes([buf[5], buf[6], buf[7], buf[8]]) as usize;
    Some(HEADER_SIZE + body_len)
}

/// Encode a v5 frame around an envelope (header + body).
///
/// Produces: [3-byte LE header][3-byte CRC24][payload][4-byte CRC32]
/// where payload = 9-byte envelope header + envelope body.
pub fn encode_v5_frame(envelope_header: &FrameHeader, body: &[u8], dst: &mut BytesMut) {
    // The envelope header is a fixed 9 bytes, so the payload length is known
    // before any byte moves.
    let payload_len = HEADER_SIZE + body.len();

    if payload_len <= V5_MAX_PAYLOAD {
        // Emit straight into `dst`: reserve once, leave a 9-byte hole for the
        // envelope header, write header + `body`, then fill that hole and the
        // trailing CRC32 by index. The previous form materialised the whole
        // envelope in a scratch `BytesMut` and then copied it again through
        // `put_v5_frame`, so every response body was memcpy'd twice.
        let frame_start = dst.len();
        dst.reserve(V5_FRAME_HEADER_SIZE + payload_len + V5_CRC32_SIZE);
        dst.resize(frame_start + V5_FRAME_HEADER_SIZE, 0);
        // The payload — envelope header then body — begins immediately after
        // the 6-byte frame header, so capture that offset before writing.
        let payload_start = dst.len();
        debug_assert_eq!(payload_start - frame_start, V5_FRAME_HEADER_SIZE);
        envelope_header.encode(dst);
        dst.put_slice(body);
        debug_assert_eq!(dst.len() - payload_start, payload_len);
        dst.resize(dst.len() + V5_CRC32_SIZE, 0);
        write_v5_frame_fields(payload_start, payload_len, true, dst);
        return;
    }

    // Oversize: split across consecutive NON-self-contained frames. Every
    // slice carries isSelfContained=0 — there is no self-contained terminator.
    // The receiver reassembles by reading the envelope header's length field
    // and accumulating until it is satisfied (see `decode_v5_frame`). This
    // matches the DataStax Java driver's SegmentToFrameDecoder.
    //
    // Previously this asserted, which panicked the CQL runtime thread and
    // dropped the connection for any response page over 128 KiB.
    //
    // Kept on the scratch-envelope form: putting each slice's 6-byte header
    // contiguously ahead of it in `dst` would mean re-shifting the tail once
    // per slice. Pages this large are rare, so the simpler form wins there.
    let mut envelope = BytesMut::with_capacity(payload_len);
    envelope_header.encode(&mut envelope);
    envelope.put_slice(body);

    for slice in envelope.chunks(V5_MAX_PAYLOAD) {
        put_v5_frame(slice, false, dst);
    }
}

/// Encode a v5 message on a connection where compression was negotiated.
///
/// Two things differ from the uncompressed form. The segment header is FIVE
/// bytes wide (payload length, uncompressed length, flag), and the uncompressed
/// length travels in that header instead of the 4-byte prefix the v4 helpers
/// use. Every segment on such a connection carries the wide header, including
/// segments this function chose not to compress (their uncompressed length is
/// 0), because the receiver picks the header width from the negotiation.
///
/// Compression is applied per segment, matching the reference driver: it chunks
/// the message first, then compresses each chunk. Compressing once and then
/// splitting would leave the receiver unable to decompress any individual
/// segment.
pub fn encode_v5_message_compressed(
    envelope_header: &FrameHeader,
    body: &[u8],
    compression: Option<Compression>,
    dst: &mut BytesMut,
) {
    let mut scratch = BytesMut::new();
    encode_v5_message_compressed_with(envelope_header, body, compression, &mut scratch, dst);
}

/// [`encode_v5_message_compressed`] with a caller-owned envelope buffer, which
/// the codec reuses across responses.
///
/// A segment is compressed straight into `dst`. The previous form compressed
/// into one vector, copied it behind a 4-byte length prefix into a second, and
/// then copied that into `dst`: three allocations and two extra copies per
/// response, on top of a freshly allocated envelope (t_8cac6a73).
fn encode_v5_message_compressed_with(
    envelope_header: &FrameHeader,
    body: &[u8],
    compression: Option<Compression>,
    scratch: &mut BytesMut,
    dst: &mut BytesMut,
) {
    scratch.clear();
    scratch.reserve(HEADER_SIZE + body.len());
    envelope_header.encode(scratch);
    scratch.put_slice(body);

    let segment_count = scratch.len().div_ceil(V5_MAX_PAYLOAD).max(1);
    // Only a message that fits in one segment is self-contained; a split message
    // ends by the envelope's own length field, not by a terminator.
    let self_contained = segment_count == 1;

    for chunk in scratch.chunks(V5_MAX_PAYLOAD) {
        match compression {
            None => put_v5_frame_with_uncompressed_len(chunk, 0, self_contained, dst),
            Some(Compression::Lz4) => put_v5_lz4_segment(chunk, self_contained, dst),
            // v5 defines no Snappy segment format (native_protocol_v5.spec
            // §2.3.2), and the server refuses Snappy at a v5 STARTUP (CQL-36).
            // A codec configured this way sends its segments uncompressed,
            // which §2.3.2 allows on any compressed connection.
            Some(Compression::Snappy) => {
                put_v5_frame_with_uncompressed_len(chunk, 0, self_contained, dst)
            }
        }
    }
}

/// Append one LZ4 v5 segment for `chunk`, compressing straight into `dst`.
///
/// Reserves the wide header, the CRC24, LZ4's worst-case output and the CRC32,
/// compresses into that space, then fills the header and trailer by index. A
/// chunk that does not shrink is written raw with uncompressed length 0, as
/// the reference driver does.
fn put_v5_lz4_segment(chunk: &[u8], self_contained: bool, dst: &mut BytesMut) {
    debug_assert!(chunk.len() <= V5_MAX_PAYLOAD);
    let frame_start = dst.len();
    let payload_start = frame_start + V5_COMPRESSED_HEADER_SIZE + V5_CRC24_SIZE;
    let max_out = lz4_flex::block::get_maximum_output_size(chunk.len());
    dst.resize(payload_start + max_out, 0);
    let compressed_len = match lz4_flex::block::compress_into(chunk, &mut dst[payload_start..]) {
        Ok(n) => n,
        Err(error) => {
            // The output space is LZ4's own worst case, so this means the
            // library broke its contract. Send the chunk raw rather than drop
            // the response, and say so.
            tracing::warn!(%error, "v5 LZ4 compress_into refused its worst-case buffer; sending raw");
            usize::MAX
        }
    };
    if compressed_len >= chunk.len() {
        dst.truncate(frame_start);
        put_v5_frame_with_uncompressed_len(chunk, 0, self_contained, dst);
        return;
    }
    dst.truncate(payload_start + compressed_len);
    let header = v5_wide_header(compressed_len, chunk.len(), self_contained);
    dst[frame_start..payload_start].copy_from_slice(&header);
    let crc32 = crc32_ieee_v5(&dst[payload_start..]);
    dst.put_u32_le(crc32);
}

/// The FIVE-byte compressed-connection segment header followed by its CRC24.
fn v5_wide_header(
    payload_len: usize,
    uncompressed_len: usize,
    self_contained: bool,
) -> [u8; V5_COMPRESSED_HEADER_SIZE + V5_CRC24_SIZE] {
    debug_assert!(payload_len <= V5_MAX_PAYLOAD);
    debug_assert!(uncompressed_len <= V5_MAX_PAYLOAD);
    let mut header_bits: u64 = payload_len as u64;
    header_bits |= (uncompressed_len as u64) << 17;
    if self_contained {
        header_bits |= 1 << 34;
    }
    let h_bytes = header_bits.to_le_bytes();
    let crc24_bytes = crc24(&h_bytes[..V5_COMPRESSED_HEADER_SIZE]).to_le_bytes();
    let mut out = [0u8; V5_COMPRESSED_HEADER_SIZE + V5_CRC24_SIZE];
    out[..V5_COMPRESSED_HEADER_SIZE].copy_from_slice(&h_bytes[..V5_COMPRESSED_HEADER_SIZE]);
    out[V5_COMPRESSED_HEADER_SIZE..].copy_from_slice(&crc24_bytes[..V5_CRC24_SIZE]);
    out
}

/// Append one v5 frame using the FIVE-byte (compressed-connection) header,
/// where `uncompressed_len == 0` means this frame's payload is not compressed.
fn put_v5_frame_with_uncompressed_len(
    payload: &[u8],
    uncompressed_len: usize,
    self_contained: bool,
    dst: &mut BytesMut,
) {
    let header = v5_wide_header(payload.len(), uncompressed_len, self_contained);
    dst.reserve(header.len() + payload.len() + V5_CRC32_SIZE);
    dst.put_slice(&header);
    dst.put_slice(payload);
    dst.put_u32_le(crc32_ieee_v5(payload));
}

/// Fill the 3-byte length/flags header, its CRC24, and the trailing CRC32 of a
/// single v5 frame whose `len`-byte payload already sits at `payload_start`.
///
/// The header slot and the trailing CRC32 slot must already be reserved in
/// `dst` (the caller does this with `resize`), so nothing moves here.
fn write_v5_frame_fields(
    payload_start: usize,
    len: usize,
    self_contained: bool,
    dst: &mut BytesMut,
) {
    debug_assert!(len <= V5_MAX_PAYLOAD);
    let mut header_bits: u32 = len as u32;
    if self_contained {
        header_bits |= 1 << 17;
    }
    let h_bytes = header_bits.to_le_bytes();
    let crc24_bytes = crc24(&h_bytes[..3]).to_le_bytes();
    let crc32 = crc32_ieee_v5(&dst[payload_start..payload_start + len]);

    let header_start = payload_start - V5_FRAME_HEADER_SIZE;
    dst[header_start..header_start + 3].copy_from_slice(&h_bytes[..3]);
    dst[header_start + 3..header_start + V5_FRAME_HEADER_SIZE].copy_from_slice(&crc24_bytes[..3]);
    let crc_start = payload_start + len;
    dst[crc_start..crc_start + V5_CRC32_SIZE].copy_from_slice(&crc32.to_le_bytes());
}

/// Append exactly one v5 frame wrapping `payload`.
///
/// `payload` must already be at most [`V5_MAX_PAYLOAD`] bytes; callers are
/// responsible for slicing. Writes the 3-byte length/flag header, its CRC24,
/// the payload, and the payload's CRC32.
fn put_v5_frame(payload: &[u8], self_contained: bool, dst: &mut BytesMut) {
    debug_assert!(payload.len() <= V5_MAX_PAYLOAD);

    // 3-byte header: payload_length(17 bits) | isSelfContained(1 bit) | padding(6 bits)
    let mut header_bits: u32 = payload.len() as u32;
    if self_contained {
        header_bits |= 1 << 17;
    }
    let h_bytes = header_bits.to_le_bytes(); // [b0, b1, b2, _]
    let crc24_bytes = crc24(&h_bytes[..3]).to_le_bytes();

    dst.reserve(V5_FRAME_HEADER_SIZE + payload.len() + V5_CRC32_SIZE);
    dst.put_slice(&h_bytes[..3]);
    dst.put_slice(&crc24_bytes[..3]);
    dst.put_slice(payload);
    dst.put_u32_le(crc32_ieee_v5(payload));
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- Task 2: Opcode and FrameHeader tests ---

    #[test]
    fn opcode_from_u8_roundtrip() {
        for &(byte, expected) in &[
            (0x00, Opcode::Error),
            (0x01, Opcode::Startup),
            (0x02, Opcode::Ready),
            (0x03, Opcode::Authenticate),
            (0x05, Opcode::Options),
            (0x06, Opcode::Supported),
            (0x07, Opcode::Query),
            (0x08, Opcode::Result),
            (0x09, Opcode::Prepare),
            (0x0A, Opcode::Execute),
            (0x0B, Opcode::Register),
            (0x0C, Opcode::Event),
            (0x0D, Opcode::Batch),
            (0x0E, Opcode::AuthChallenge),
            (0x0F, Opcode::AuthResponse),
            (0x10, Opcode::AuthSuccess),
        ] {
            let op = Opcode::try_from(byte).unwrap();
            assert_eq!(op, expected);
            assert_eq!(op as u8, byte);
        }
    }

    #[test]
    fn opcode_from_invalid_byte() {
        assert!(Opcode::try_from(0x04).is_err()); // deprecated CREDENTIALS
        assert!(Opcode::try_from(0xFF).is_err());
    }

    #[test]
    fn frame_header_size_is_9() {
        assert_eq!(HEADER_SIZE, 9);
    }

    #[test]
    fn frame_header_encode_decode_roundtrip() {
        let header = FrameHeader {
            version: VERSION_RESPONSE,
            flags: 0,
            stream_id: 42,
            opcode: Opcode::Result,
            length: 1024,
        };
        let mut buf = BytesMut::with_capacity(HEADER_SIZE);
        header.encode(&mut buf);
        assert_eq!(buf.len(), HEADER_SIZE);

        let decoded = FrameHeader::decode(&buf).unwrap();
        assert_eq!(decoded.version, header.version);
        assert_eq!(decoded.flags, header.flags);
        assert_eq!(decoded.stream_id, header.stream_id);
        assert_eq!(decoded.opcode, header.opcode);
        assert_eq!(decoded.length, header.length);
    }

    #[test]
    fn frame_header_negative_stream_id() {
        let header = FrameHeader {
            version: VERSION_REQUEST,
            flags: 0,
            stream_id: -1,
            opcode: Opcode::Query,
            length: 0,
        };
        let mut buf = BytesMut::with_capacity(HEADER_SIZE);
        header.encode(&mut buf);
        let decoded = FrameHeader::decode(&buf).unwrap();
        assert_eq!(decoded.stream_id, -1);
    }

    // --- Task 3: CqlCodec tests ---

    #[test]
    fn codec_decode_complete_frame() {
        let mut codec = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        let mut buf = BytesMut::new();
        let header = FrameHeader {
            version: 0x04, // v4 request — v5 uses different envelope
            flags: 0,
            stream_id: 1,
            opcode: Opcode::Startup,
            length: 0,
        };
        header.encode(&mut buf);
        let frame = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(frame.header.opcode, Opcode::Startup);
        assert_eq!(frame.header.stream_id, 1);
        assert!(frame.body.is_empty());
    }

    #[test]
    fn codec_accepts_v5_request_before_framing_is_enabled() {
        // Before STARTUP/READY completes the transport is still legacy envelopes,
        // so a v5 request is decoded as a plain 9-byte envelope.
        let mut codec = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        assert!(!codec.is_v5_framed());
        let mut buf = BytesMut::new();
        let header = FrameHeader {
            version: 0x05,
            flags: 0x10, // USE_BETA (ignored now that v5 is stable)
            stream_id: 0,
            opcode: Opcode::Query,
            length: 4,
        };
        header.encode(&mut buf);
        buf.put_slice(&[0x00, 0x00, 0x00, 0x00]);

        let frame = codec
            .decode(&mut buf)
            .unwrap()
            .expect("v5 legacy envelope should decode");
        assert_eq!(frame.header.version, 0x05);
        assert_eq!(frame.header.opcode, Opcode::Query);
    }

    #[test]
    fn codec_decode_incomplete_header() {
        let mut codec = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        let mut buf = BytesMut::from(&[0x04, 0x00, 0x00][..]);
        assert!(codec.decode(&mut buf).unwrap().is_none());
    }

    #[test]
    fn codec_decode_incomplete_body() {
        let mut codec = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        let mut buf = BytesMut::new();
        let header = FrameHeader {
            version: 0x04,
            flags: 0,
            stream_id: 0,
            opcode: Opcode::Query,
            length: 100,
        };
        header.encode(&mut buf);
        buf.put_slice(&[0u8; 50]);
        assert!(codec.decode(&mut buf).unwrap().is_none());
    }

    #[test]
    fn codec_reject_oversized_frame() {
        let mut codec = CqlCodec::new(1024);
        let mut buf = BytesMut::new();
        let header = FrameHeader {
            version: 0x04,
            flags: 0,
            stream_id: 0,
            opcode: Opcode::Query,
            length: 2048,
        };
        header.encode(&mut buf);
        assert!(codec.decode(&mut buf).is_err());
    }

    #[test]
    fn codec_encode_frame() {
        let mut codec = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        let frame = CqlFrame {
            header: FrameHeader {
                version: VERSION_RESPONSE,
                flags: 0,
                stream_id: 5,
                opcode: Opcode::Result,
                length: 0,
            },
            body: BytesMut::from(&b"hello"[..]).freeze(),
        };
        let mut buf = BytesMut::new();
        codec.encode(frame, &mut buf).unwrap();
        assert_eq!(buf.len(), 14);
        let decoded_header = FrameHeader::decode(&buf).unwrap();
        assert_eq!(decoded_header.length, 5);
    }

    // --- Task 14: STREAMING flag tests ---

    #[test]
    fn streaming_flag_constant() {
        assert_eq!(STREAMING_FLAG, 0x10);
    }

    #[test]
    fn streaming_response_header_has_flag() {
        let header = FrameHeader::streaming_response(42, Opcode::Result);
        assert_ne!(header.flags & STREAMING_FLAG, 0);
        assert_eq!(header.stream_id, 42);
        assert_eq!(header.version, VERSION_RESPONSE);
    }

    #[test]
    fn normal_response_header_no_streaming_flag() {
        let header = FrameHeader {
            version: VERSION_RESPONSE,
            flags: 0,
            stream_id: 1,
            opcode: Opcode::Result,
            length: 0,
        };
        assert_eq!(header.flags & STREAMING_FLAG, 0);
    }

    #[test]
    fn streaming_response_roundtrip() {
        let header = FrameHeader::streaming_response(7, Opcode::Result);
        let mut buf = BytesMut::with_capacity(HEADER_SIZE);
        header.encode(&mut buf);
        let decoded = FrameHeader::decode(&buf).unwrap();
        assert_ne!(decoded.flags & STREAMING_FLAG, 0);
        assert_eq!(decoded.stream_id, 7);
        assert_eq!(decoded.opcode, Opcode::Result);
    }

    // --- Compression tests ---

    #[test]
    fn test_compression_flag_constants() {
        assert_eq!(COMPRESSION_FLAG, 0x01);
        // Ensure compression and streaming flags don't overlap.
        assert_eq!(COMPRESSION_FLAG & STREAMING_FLAG, 0);
    }

    #[test]
    fn test_compression_from_protocol_name() {
        assert_eq!(
            Compression::from_protocol_name("lz4"),
            Some(Compression::Lz4)
        );
        assert_eq!(
            Compression::from_protocol_name("snappy"),
            Some(Compression::Snappy)
        );
        assert_eq!(
            Compression::from_protocol_name("LZ4"),
            Some(Compression::Lz4)
        );
        assert_eq!(
            Compression::from_protocol_name("Snappy"),
            Some(Compression::Snappy)
        );
        assert_eq!(Compression::from_protocol_name("zstd"), None);
        assert_eq!(Compression::from_protocol_name(""), None);
    }

    #[test]
    fn test_compression_protocol_name() {
        assert_eq!(Compression::Lz4.protocol_name(), "lz4");
        assert_eq!(Compression::Snappy.protocol_name(), "snappy");
    }

    #[test]
    fn test_compress_decompress_lz4() {
        let data = b"Hello, world! This is a test of LZ4 compression in CQL v5 frames.";
        let compressed = compress_lz4(data);
        // First 4 bytes should be the uncompressed length in big-endian.
        let len = u32::from_be_bytes([compressed[0], compressed[1], compressed[2], compressed[3]]);
        assert_eq!(len as usize, data.len());
        let decompressed = decompress_lz4(&compressed).unwrap();
        assert_eq!(decompressed, data);
    }

    #[test]
    fn test_compress_decompress_snappy() {
        let data = b"Hello, world! This is a test of Snappy compression in CQL v4 frames.";
        let compressed = compress_snappy(data).expect("compress");
        let decompressed = decompress_snappy(&compressed).unwrap();
        assert_eq!(decompressed, data);
    }

    #[test]
    fn test_lz4_empty_data() {
        let data = b"";
        let compressed = compress_lz4(data);
        // Uncompressed length should be 0.
        let len = u32::from_be_bytes([compressed[0], compressed[1], compressed[2], compressed[3]]);
        assert_eq!(len, 0);
        let decompressed = decompress_lz4(&compressed).unwrap();
        assert!(decompressed.is_empty());
    }

    #[test]
    fn test_lz4_too_short() {
        let result = decompress_lz4(&[0x00, 0x01]);
        assert!(result.is_err());
    }

    #[test]
    fn test_snappy_empty_data() {
        let data = b"";
        let compressed = compress_snappy(data).expect("compress");
        let decompressed = decompress_snappy(&compressed).unwrap();
        assert!(decompressed.is_empty());
    }

    #[test]
    fn test_codec_with_lz4_compression() {
        let mut encoder = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        encoder.set_compression(Compression::Lz4);

        // Create a frame with a compressible body (repeated data).
        let body_data = vec![b'A'; 200];
        let frame = CqlFrame {
            header: FrameHeader {
                version: VERSION_RESPONSE,
                flags: 0,
                stream_id: 1,
                opcode: Opcode::Result,
                length: 0,
            },
            body: Bytes::from(body_data.clone()),
        };

        let mut buf = BytesMut::new();
        encoder.encode(frame, &mut buf).unwrap();

        // The encoded header should have the compression flag set.
        let header = FrameHeader::decode(&buf).unwrap();
        assert_ne!(
            header.flags & COMPRESSION_FLAG,
            0,
            "compression flag should be set"
        );

        // Decode it back.
        let mut decoder = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        decoder.set_compression(Compression::Lz4);
        let decoded = decoder.decode(&mut buf).unwrap().unwrap();
        assert_eq!(decoded.body.as_ref(), &body_data[..]);
    }

    #[test]
    fn test_codec_with_snappy_compression() {
        let mut encoder = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        encoder.set_compression(Compression::Snappy);

        // Create a frame with a compressible body (repeated data).
        let body_data = vec![b'B'; 200];
        let frame = CqlFrame {
            header: FrameHeader {
                version: VERSION_RESPONSE,
                flags: 0,
                stream_id: 2,
                opcode: Opcode::Result,
                length: 0,
            },
            body: Bytes::from(body_data.clone()),
        };

        let mut buf = BytesMut::new();
        encoder.encode(frame, &mut buf).unwrap();

        // The encoded header should have the compression flag set.
        let header = FrameHeader::decode(&buf).unwrap();
        assert_ne!(
            header.flags & COMPRESSION_FLAG,
            0,
            "compression flag should be set"
        );

        // Decode it back.
        let mut decoder = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        decoder.set_compression(Compression::Snappy);
        let decoded = decoder.decode(&mut buf).unwrap().unwrap();
        assert_eq!(decoded.body.as_ref(), &body_data[..]);
    }

    #[test]
    fn test_codec_no_compression_default() {
        let mut encoder = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        // No compression set — default.

        let body_data = vec![b'C'; 200];
        let frame = CqlFrame {
            header: FrameHeader {
                version: VERSION_RESPONSE,
                flags: 0,
                stream_id: 3,
                opcode: Opcode::Result,
                length: 0,
            },
            body: Bytes::from(body_data.clone()),
        };

        let mut buf = BytesMut::new();
        encoder.encode(frame, &mut buf).unwrap();

        // The encoded header should NOT have the compression flag.
        let header = FrameHeader::decode(&buf).unwrap();
        assert_eq!(
            header.flags & COMPRESSION_FLAG,
            0,
            "compression flag should not be set"
        );
        // Body length should match original (no compression overhead).
        assert_eq!(header.length as usize, body_data.len());

        // Decode it back.
        let mut decoder = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        let decoded = decoder.decode(&mut buf).unwrap().unwrap();
        assert_eq!(decoded.body.as_ref(), &body_data[..]);
    }

    #[test]
    fn test_compressed_frame_smaller_than_original() {
        // Highly compressible data: 1000 bytes of the same byte.
        let body_data = vec![b'X'; 1000];
        let lz4_compressed = compress_lz4(&body_data);
        let snappy_compressed = compress_snappy(&body_data).expect("compress");

        assert!(
            lz4_compressed.len() < body_data.len(),
            "LZ4 compressed size ({}) should be smaller than original ({})",
            lz4_compressed.len(),
            body_data.len()
        );
        assert!(
            snappy_compressed.len() < body_data.len(),
            "Snappy compressed size ({}) should be smaller than original ({})",
            snappy_compressed.len(),
            body_data.len()
        );
    }

    #[test]
    fn test_codec_compressed_flag_not_set_for_uncompressible_data() {
        let mut encoder = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        encoder.set_compression(Compression::Lz4);

        // Very short data that won't compress well (compression overhead > savings).
        let body_data = vec![0x42; 3];
        let frame = CqlFrame {
            header: FrameHeader {
                version: VERSION_RESPONSE,
                flags: 0,
                stream_id: 4,
                opcode: Opcode::Result,
                length: 0,
            },
            body: Bytes::from(body_data.clone()),
        };

        let mut buf = BytesMut::new();
        encoder.encode(frame, &mut buf).unwrap();

        let header = FrameHeader::decode(&buf).unwrap();
        // For very small data, compression may increase size, so flag should NOT be set.
        if header.flags & COMPRESSION_FLAG == 0 {
            // Uncompressed — body should be original.
            assert_eq!(header.length as usize, body_data.len());
        }
        // Either way, decoding should work.
        let mut decoder = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        decoder.set_compression(Compression::Lz4);
        let decoded = decoder.decode(&mut buf).unwrap().unwrap();
        assert_eq!(decoded.body.as_ref(), &body_data[..]);
    }

    #[test]
    fn test_error_frames_remain_uncompressed_with_lz4_enabled() {
        let mut encoder = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        encoder.set_compression(Compression::Lz4);

        let body = crate::error::CqlError::write_timeout(
            ferrosa_cluster::consistency::ConsistencyLevel::LocalQuorum,
            1,
            2,
            "SIMPLE",
        )
        .encode_body();

        let frame = CqlFrame {
            header: FrameHeader {
                version: VERSION_RESPONSE,
                flags: 0,
                stream_id: 7,
                opcode: Opcode::Error,
                length: 0,
            },
            body: body.clone().freeze(),
        };

        let mut buf = BytesMut::new();
        encoder.encode(frame, &mut buf).unwrap();

        let header = FrameHeader::decode(&buf).unwrap();
        assert_eq!(header.opcode, Opcode::Error);
        assert_eq!(header.flags & COMPRESSION_FLAG, 0);
        assert_eq!(header.length as usize, body.len());

        let mut decoder = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        decoder.set_compression(Compression::Lz4);
        let decoded = decoder.decode(&mut buf).unwrap().unwrap();
        assert_eq!(decoded.body.as_ref(), &body[..]);

        let mut cursor = decoded.body.as_ref();
        assert_eq!(cursor.get_u32(), 0x1100);
        let msg_len = cursor.get_u16() as usize;
        cursor.advance(msg_len);
        assert_eq!(
            cursor.get_u16(),
            ferrosa_cluster::consistency::ConsistencyLevel::LocalQuorum.to_wire()
        );
        assert_eq!(cursor.get_i32(), 1);
        assert_eq!(cursor.get_i32(), 2);
        let write_type_len = cursor.get_u16() as usize;
        assert_eq!(&cursor[..write_type_len], b"SIMPLE");
    }

    #[test]
    fn version_response_is_v4() {
        assert_eq!(VERSION_RESPONSE, 0x84);
    }

    #[test]
    fn codec_accepts_v5_startup_before_framing_is_enabled() {
        // ferrosa now supports native protocol v5. The STARTUP/READY exchange
        // still uses legacy 9-byte envelopes; modern v5 framing is enabled
        // by the connection handler only after READY succeeds.
        let mut codec = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        let mut buf = BytesMut::new();
        let header = FrameHeader {
            version: 0x05,
            flags: 0,
            stream_id: 0,
            opcode: Opcode::Startup,
            length: 0,
        };
        header.encode(&mut buf);
        let frame = codec
            .decode(&mut buf)
            .unwrap()
            .expect("v5 STARTUP should decode as legacy envelope");
        assert_eq!(frame.header.version, 0x05);
        assert_eq!(frame.header.opcode, Opcode::Startup);
    }

    #[test]
    fn codec_rejects_v6_request() {
        let mut codec = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        let mut buf = BytesMut::from(&[0x06, 0x00, 0x00, 0x01, 0x01, 0x00, 0x00, 0x00, 0x00][..]);
        let result = codec.decode(&mut buf);
        assert!(result.is_err(), "v6 frames should be rejected");
        let err = result.unwrap_err();
        assert!(
            matches!(
                err.kind(),
                crate::error::CqlErrorKind::ProtocolVersionMismatch {
                    requested: 6,
                    supported: 5
                }
            ),
            "should be ProtocolVersionMismatch, got: {err}"
        );
    }

    /// Regression test for the DataStax Java driver v5 frame checksum.
    ///
    /// The Java driver's native-protocol library uses `java.util.zip.CRC32`
    /// seeded with four magic bytes for the v5 frame payload checksum. This
    /// test feeds the exact v5-framed QUERY bytes captured from a Java driver
    /// control connection (`SELECT cluster_name FROM system.local`) and
    /// asserts that our decoder accepts the frame instead of rejecting it with
    /// a CRC mismatch.
    #[test]
    fn decodes_real_java_driver_v5_query_frame() {
        // Captured from DataStax Java driver 4.18.1 after v5 STARTUP/READY.
        // Frame layout: 3-byte LE header | 3-byte CRC24 | 9-byte envelope |
        // payload | 4-byte CRC32.
        #[rustfmt::skip]
        let frame: Vec<u8> = vec![
            0x38, 0x00, 0x02, 0x43, 0xa1, 0x53,
            0x05, 0x00, 0x00, 0x00, 0x07, 0x00, 0x00, 0x00, 0x2f,
            0x00, 0x00, 0x00, 0x25, 0x53, 0x45, 0x4c, 0x45, 0x43, 0x54,
            0x20, 0x63, 0x6c, 0x75, 0x73, 0x74, 0x65, 0x72, 0x5f, 0x6e,
            0x61, 0x6d, 0x65, 0x20, 0x46, 0x52, 0x4f, 0x4d, 0x20, 0x73,
            0x79, 0x73, 0x74, 0x65, 0x6d, 0x2e, 0x6c, 0x6f, 0x63, 0x61,
            0x6c, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00,
            0x12, 0xc2, 0x55, 0x69,
        ];

        let mut codec = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        codec.enable_v5_framing();
        let mut buf = BytesMut::from(&frame[..]);
        let decoded = codec
            .decode(&mut buf)
            .expect("v5 frame should decode without CRC error")
            .expect("v5 frame should produce a complete envelope");
        assert_eq!(decoded.header.version, 0x05);
        assert_eq!(decoded.header.opcode, Opcode::Query);
        assert_eq!(decoded.header.stream_id, 0);
        assert_eq!(decoded.header.flags, 0);
    }

    // --- v5 multi-frame (non-self-contained) encoding ---
    //
    // An envelope larger than V5_MAX_PAYLOAD must be split across several
    // frames. Per the CQL v5 spec every slice carries isSelfContained=0, and
    // the receiver knows the envelope is complete when the accumulated bytes
    // satisfy the 9-byte envelope header's length field — there is no
    // terminating self-contained frame. (Confirmed against the DataStax Java
    // driver's SegmentToFrameDecoder, which computes
    // `targetLength = header_size + decodeBodySize(slice)` and completes on
    // `accumulatedLength == targetLength`.)
    //
    // Before this change `encode_v5_frame` asserted on oversize payloads,
    // panicking the CQL runtime thread and dropping the client connection —
    // reachable from any ordinary `SELECT *` with a large enough page.

    /// Split `buf` into (payload, is_self_contained) pairs, validating CRCs.
    fn split_v5_frames(buf: &[u8]) -> Vec<(Vec<u8>, bool)> {
        let mut out = Vec::new();
        let mut i = 0;
        while i < buf.len() {
            assert!(
                i + V5_FRAME_HEADER_SIZE <= buf.len(),
                "truncated v5 frame header at {i}"
            );
            let bits = buf[i] as u32 | ((buf[i + 1] as u32) << 8) | ((buf[i + 2] as u32) << 16);
            let len = (bits & 0x1FFFF) as usize;
            let self_contained = (bits >> 17) & 1 == 1;
            let expect_crc24 =
                buf[i + 3] as u32 | ((buf[i + 4] as u32) << 8) | ((buf[i + 5] as u32) << 16);
            assert_eq!(crc24(&buf[i..i + 3]), expect_crc24, "header CRC24 at {i}");
            let ps = i + V5_FRAME_HEADER_SIZE;
            let pe = ps + len;
            assert!(
                pe + V5_CRC32_SIZE <= buf.len(),
                "truncated v5 payload at {i}"
            );
            let expect_crc32 = u32::from_le_bytes([buf[pe], buf[pe + 1], buf[pe + 2], buf[pe + 3]]);
            assert_eq!(
                crc32_ieee_v5(&buf[ps..pe]),
                expect_crc32,
                "payload CRC32 at {i}"
            );
            out.push((buf[ps..pe].to_vec(), self_contained));
            i = pe + V5_CRC32_SIZE;
        }
        out
    }

    /// Feed a whole encoded stream through the codec and return the single
    /// envelope it reassembles. Intermediate slices decode to `None`, so this
    /// drains until the buffer is empty rather than stopping at the first one.
    /// Asserts that exactly one envelope comes out.
    fn drain_one_envelope(codec: &mut CqlCodec, buf: &mut BytesMut) -> Option<CqlFrame> {
        let mut out = None;
        let mut guard = 0;
        while !buf.is_empty() {
            guard += 1;
            assert!(guard < 10_000, "decode made no progress");
            match codec.decode(buf).expect("decode must not error") {
                Some(f) => {
                    assert!(out.is_none(), "only one envelope should be produced");
                    out = Some(f);
                }
                None if buf.is_empty() => break,
                None => {}
            }
        }
        out
    }

    // -- Progress: a buffered slice is never stranded --------------------------------
    //
    // `tokio_util::codec::Framed` calls `decode` again only after another socket read
    // (or after `decode` returned a frame). So `Ok(None)` is a promise: "the buffer
    // does not hold the rest of anything I can use". A decoder that consumes one slice
    // of a split v5 message and returns `Ok(None)` while the next slice is already
    // buffered breaks that promise: if the client sent the whole message in one write,
    // no further read ever comes, the request is never executed and the client waits
    // forever. Seen in production as conditional writes whose payload crossed 128 KiB
    // and never got a reply. The Lean model is `Ferrosa.Cql.V5Framing`.

    fn request_header(body_len: usize, stream_id: i16) -> FrameHeader {
        FrameHeader {
            version: 0x05,
            flags: 0,
            stream_id,
            opcode: Opcode::Query,
            length: body_len as u32,
        }
    }

    fn patterned(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i % 251) as u8).collect()
    }

    #[test]
    fn a_split_message_whose_slices_are_all_buffered_decodes_in_one_call() {
        // Just over one segment: the second slice is tiny, the shape that hung.
        for body_len in [
            V5_MAX_PAYLOAD - HEADER_SIZE + 1,
            V5_MAX_PAYLOAD + 40,
            V5_MAX_PAYLOAD * 7 / 2,
        ] {
            let body = patterned(body_len);
            let mut buf = BytesMut::new();
            encode_v5_frame(&request_header(body.len(), 3), &body, &mut buf);

            let mut codec = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
            codec.enable_v5_framing();

            let frame = codec
                .decode(&mut buf)
                .expect("decode must not error")
                .unwrap_or_else(|| {
                    panic!("body {body_len}: every slice is buffered, yet decode returned None")
                });
            assert_eq!(&frame.body[..], &body[..]);
            assert!(buf.is_empty(), "every slice must be consumed");
        }
    }

    #[test]
    fn a_split_compressed_message_whose_slices_are_all_buffered_decodes_in_one_call() {
        let body = patterned(V5_MAX_PAYLOAD * 2 + 17);
        let mut buf = BytesMut::new();
        encode_v5_message_compressed(
            &request_header(body.len(), 4),
            &body,
            Some(Compression::Lz4),
            &mut buf,
        );

        let mut codec = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        codec.set_compression(Compression::Lz4);
        codec.enable_v5_framing();

        let frame = codec
            .decode(&mut buf)
            .expect("decode must not error")
            .expect("every compressed slice is buffered, yet decode returned None");
        assert_eq!(&frame.body[..], &body[..]);
        assert!(buf.is_empty());
    }

    /// The connection loop encodes several responses into one write buffer
    /// and flushes once. Each response must still be framed on its own: the
    /// bytes are those of separate sends, no segment exceeds the v5 payload
    /// limit (the encoder's debug assertions and the decoder both check it),
    /// and a response larger than one segment is still split.
    ///
    /// This held before responses were coalesced (the encoder appends to
    /// whatever the buffer holds); it pins that the batch relies on it.
    #[tokio::test]
    async fn frames_fed_into_one_buffer_keep_their_own_v5_segments() {
        use futures::SinkExt;
        use tokio::io::AsyncReadExt;
        use tokio_util::codec::Framed;

        let bodies = [
            patterned(48),
            patterned(V5_MAX_PAYLOAD * 2 + 17),
            patterned(96),
        ];
        let v5_lz4 = || {
            let mut codec = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
            codec.set_compression(Compression::Lz4);
            codec.enable_v5_framing();
            codec
        };
        let frames = || {
            bodies.iter().enumerate().map(|(i, body)| CqlFrame {
                header: request_header(body.len(), i as i16 + 1),
                body: Bytes::copy_from_slice(body),
            })
        };

        let mut unbatched = BytesMut::new();
        let mut codec = v5_lz4();
        for frame in frames() {
            codec.encode(frame, &mut unbatched).unwrap();
        }

        let (server, mut client) = tokio::io::duplex(4 << 20);
        let mut framed = Framed::new(server, v5_lz4());
        for frame in frames() {
            framed.feed(frame).await.unwrap();
        }
        framed.flush().await.unwrap();
        drop(framed);
        let mut wire = Vec::new();
        client.read_to_end(&mut wire).await.unwrap();
        assert_eq!(wire, unbatched.to_vec());

        let mut decoder = v5_lz4();
        let mut buf = BytesMut::from(&wire[..]);
        let mut decoded = Vec::new();
        for _ in 0..10_000 {
            if buf.is_empty() {
                break;
            }
            if let Some(frame) = decoder.decode(&mut buf).expect("decode must not error") {
                decoded.push(frame);
            }
        }
        assert!(buf.is_empty(), "decode made no progress");
        assert_eq!(
            decoded
                .iter()
                .map(|f| f.header.stream_id)
                .collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        for (frame, body) in decoded.iter().zip(&bodies) {
            assert_eq!(&frame.body[..], &body[..]);
        }
    }

    #[test]
    fn a_request_pipelined_after_a_split_message_is_decoded_without_another_read() {
        let big = patterned(V5_MAX_PAYLOAD + 100);
        let small = patterned(32);
        let mut buf = BytesMut::new();
        encode_v5_frame(&request_header(big.len(), 5), &big, &mut buf);
        encode_v5_frame(&request_header(small.len(), 6), &small, &mut buf);

        let mut codec = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        codec.enable_v5_framing();

        let first = codec.decode(&mut buf).unwrap().expect("first message");
        let second = codec
            .decode(&mut buf)
            .unwrap()
            .expect("second message, already buffered");
        assert_eq!(first.header.stream_id, 5);
        assert_eq!(second.header.stream_id, 6);
        assert_eq!(&second.body[..], &small[..]);
        assert!(buf.is_empty());
    }

    #[test]
    fn a_split_message_arriving_a_byte_at_a_time_completes_on_its_last_byte() {
        let body = patterned(V5_MAX_PAYLOAD + 300);
        let mut wire = BytesMut::new();
        encode_v5_frame(&request_header(body.len(), 8), &body, &mut wire);

        let mut codec = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        codec.enable_v5_framing();
        let mut buf = BytesMut::new();
        let mut got = None;
        for (i, byte) in wire.iter().enumerate() {
            buf.put_u8(*byte);
            if let Some(f) = codec.decode(&mut buf).expect("decode must not error") {
                assert_eq!(
                    i,
                    wire.len() - 1,
                    "the message completes only on its last byte"
                );
                got = Some(f);
            }
        }
        assert_eq!(&got.expect("decoded").body[..], &body[..]);
    }

    #[tokio::test]
    async fn framed_reader_delivers_a_split_message_written_in_one_write() {
        use futures::StreamExt;
        use tokio::io::AsyncWriteExt;

        let body = patterned(V5_MAX_PAYLOAD + 64);
        let mut wire = BytesMut::new();
        encode_v5_frame(&request_header(body.len(), 9), &body, &mut wire);

        let (mut client, server) = tokio::io::duplex(1 << 20);
        let mut codec = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        codec.enable_v5_framing();
        // A read buffer large enough that the first read takes the whole message,
        // as a kernel socket does when the client wrote it in one go.
        let mut framed = tokio_util::codec::Framed::with_capacity(server, codec, 1 << 20);

        client.write_all(&wire).await.unwrap();
        client.flush().await.unwrap();

        let frame = tokio::time::timeout(std::time::Duration::from_secs(2), framed.next())
            .await
            .expect("the server must not wait for bytes that are already buffered")
            .expect("stream open")
            .expect("decode ok");
        assert_eq!(frame.header.stream_id, 9);
        assert_eq!(&frame.body[..], &body[..]);
    }

    fn big_header(body_len: usize) -> FrameHeader {
        FrameHeader {
            version: VERSION_RESPONSE,
            flags: 0,
            stream_id: 7,
            opcode: Opcode::Result,
            length: body_len as u32,
        }
    }

    #[test]
    fn v5_envelope_that_fits_stays_one_self_contained_frame() {
        // Largest body that still fits with its 9-byte envelope header.
        let body = vec![0xABu8; V5_MAX_PAYLOAD - HEADER_SIZE];
        let mut dst = BytesMut::new();
        encode_v5_frame(&big_header(body.len()), &body, &mut dst);

        let frames = split_v5_frames(&dst);
        assert_eq!(frames.len(), 1, "should not split when it fits");
        assert!(frames[0].1, "a fitting envelope must be self-contained");
        assert_eq!(frames[0].0.len(), V5_MAX_PAYLOAD);
    }

    #[test]
    fn v5_oversize_envelope_splits_into_non_self_contained_frames() {
        // One byte past what a single frame can hold.
        let body = vec![0x5Au8; V5_MAX_PAYLOAD - HEADER_SIZE + 1];
        let mut dst = BytesMut::new();
        encode_v5_frame(&big_header(body.len()), &body, &mut dst);

        let frames = split_v5_frames(&dst);
        assert!(frames.len() > 1, "oversize envelope must be split");
        assert!(
            frames.iter().all(|(_, sc)| !*sc),
            "every slice of a multi-frame envelope must have isSelfContained=0"
        );
        assert!(
            frames.iter().all(|(p, _)| p.len() <= V5_MAX_PAYLOAD),
            "no slice may exceed V5_MAX_PAYLOAD"
        );
        let total: usize = frames.iter().map(|(p, _)| p.len()).sum();
        assert_eq!(
            total,
            HEADER_SIZE + body.len(),
            "slices must reassemble to the whole envelope"
        );
    }

    #[test]
    fn v5_oversize_envelope_round_trips_through_the_codec() {
        // ~3.5 frames' worth, so the last slice is a partial one.
        let body: Vec<u8> = (0..(V5_MAX_PAYLOAD * 7 / 2))
            .map(|i| (i % 251) as u8)
            .collect();
        let mut dst = BytesMut::new();
        encode_v5_frame(&big_header(body.len()), &body, &mut dst);

        let mut codec = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        codec.enable_v5_framing();

        // Every slice is buffered, so ONE call must reassemble the envelope:
        // `Framed` does not call again without another read.
        let f = codec
            .decode(&mut dst)
            .expect("decode must not error")
            .expect("a complete envelope must be reassembled in one call");
        assert!(dst.is_empty());
        assert_eq!(f.header.stream_id, 7);
        assert_eq!(f.header.opcode, Opcode::Result);
        assert_eq!(f.body.len(), body.len());
        assert_eq!(&f.body[..], &body[..], "body must survive the round trip");
    }

    #[test]
    fn v5_split_is_exact_at_a_slice_boundary() {
        // Envelope length is an exact multiple of the frame payload limit —
        // an off-by-one here produces a trailing empty frame or drops bytes.
        let body = vec![0x11u8; V5_MAX_PAYLOAD * 2 - HEADER_SIZE];
        let mut dst = BytesMut::new();
        encode_v5_frame(&big_header(body.len()), &body, &mut dst);

        let frames = split_v5_frames(&dst);
        assert_eq!(frames.len(), 2, "exactly two full slices, no empty tail");
        assert!(frames.iter().all(|(p, _)| p.len() == V5_MAX_PAYLOAD));

        let mut codec = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        codec.enable_v5_framing();
        let f = drain_one_envelope(&mut codec, &mut dst).expect("must reassemble");
        assert_eq!(f.body.len(), body.len());
    }

    /// Regression test: DataStax Java driver pipelines multiple queries in a
    /// single v5 self-contained frame. The captured frame contains two QUERY
    /// envelopes: stream 0 = `SELECT * FROM system.local` and stream 1 =
    /// `SELECT * FROM system.peers_v2`. Our decoder must extract BOTH envelopes
    /// and return them on successive `decode()` calls.
    #[test]
    fn decodes_multi_envelope_v5_frame() {
        // Captured from DataStax Java driver 4.18.1 during control-connection init.
        // The driver sends both system.local and system.peers_v2 queries in one frame.
        #[rustfmt::skip]
        let frame: Vec<u8> = vec![
            // 3-byte LE header: payload_len=93 | isSelfContained=1
            0x5d, 0x00, 0x02,
            // 3-byte CRC24 of header
            0xc5, 0x52, 0x6e,
            // Envelope 1: stream=0, QUERY, body_len=36
            0x05, 0x00, 0x00, 0x00, 0x07, 0x00, 0x00, 0x00, 0x24,
            // Body: "SELECT * FROM system.local" + consistency=ONE(0x0001) + flags=0x00
            0x00, 0x00, 0x00, 0x1a, 0x53, 0x45, 0x4c, 0x45, 0x43, 0x54,
            0x20, 0x2a, 0x20, 0x46, 0x52, 0x4f, 0x4d, 0x20, 0x73, 0x79,
            0x73, 0x74, 0x65, 0x6d, 0x2e, 0x6c, 0x6f, 0x63, 0x61, 0x6c,
            0x00, 0x01, 0x00, 0x00, 0x00, 0x00,
            // Envelope 2: stream=1, QUERY, body_len=39
            0x05, 0x00, 0x00, 0x01, 0x07, 0x00, 0x00, 0x00, 0x27,
            // Body: "SELECT * FROM system.peers_v2" + consistency=ONE(0x0001) + flags=0x00
            0x00, 0x00, 0x00, 0x1d, 0x53, 0x45, 0x4c, 0x45, 0x43, 0x54,
            0x20, 0x2a, 0x20, 0x46, 0x52, 0x4f, 0x4d, 0x20, 0x73, 0x79,
            0x73, 0x74, 0x65, 0x6d, 0x2e, 0x70, 0x65, 0x65, 0x72, 0x73,
            0x5f, 0x76, 0x32, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00,
            // 4-byte CRC32 of payload
            0x43, 0x4e, 0xcd, 0x96,
        ];

        let mut codec = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        codec.enable_v5_framing();
        let mut buf = BytesMut::from(&frame[..]);

        // First decode: should return envelope 1 (stream 0)
        let frame1 = codec
            .decode(&mut buf)
            .expect("first v5 envelope should decode")
            .expect("should have a frame");
        assert_eq!(frame1.header.stream_id, 0);
        assert_eq!(frame1.header.opcode, Opcode::Query);

        // Second decode: should return envelope 2 (stream 1) from pending queue
        let frame2 = codec
            .decode(&mut buf)
            .expect("second v5 envelope should decode")
            .expect("should have a second frame");
        assert_eq!(frame2.header.stream_id, 1);
        assert_eq!(frame2.header.opcode, Opcode::Query);

        // Third decode: no more pending, no more data
        let frame3 = codec.decode(&mut buf).expect("should be Ok(None)");
        assert!(frame3.is_none(), "no more frames expected");
    }

    #[test]
    fn test_decoder_rejects_compressed_frame_without_negotiation() {
        // Manually encode a frame with the COMPRESSION_FLAG set but no
        // compression configured on the decoder.
        let body = compress_lz4(b"test data");
        let mut buf = BytesMut::new();
        let header = FrameHeader {
            version: 0x04,
            flags: COMPRESSION_FLAG,
            stream_id: 1,
            opcode: Opcode::Query,
            length: body.len() as u32,
        };
        header.encode(&mut buf);
        buf.put_slice(&body);

        let mut decoder = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        // No compression set.
        let result = decoder.decode(&mut buf);
        assert!(
            result.is_err(),
            "should reject compressed frame without negotiation"
        );
    }

    /// The DataStax Java driver (4.x) on protocol v5 sends every request as a
    /// segment-compressed frame whose inner envelope ALSO carries the
    /// `COMPRESSION_FLAG` bit.
    ///
    /// That bit is deprecated and ignored in v5 — the spec says compression is
    /// "set for the lifetime of a connection and applies to all messages"
    /// (native_protocol_v5.spec §2.4.1.2) — but the driver's
    /// `FrameCodec.computeFlags` still sets it for anything that is not STARTUP
    /// or OPTIONS. Reading it a second time inside `emit_envelopes` therefore
    /// ran LZ4 over an already-decompressed body: the first four bytes of a
    /// QUERY body are the query-string length, which was taken as an
    /// uncompressed-length prefix, and `lz4_flex` reported
    /// "the offset to copy is not contained in the decompressed buffer" before
    /// closing the connection (issue #664).
    #[test]
    fn a_v5_envelope_carrying_the_deprecated_compression_flag_is_not_decompressed_again() {
        // A real v5 QUERY body: long-string query text, consistency, flags.
        let query = b"SELECT cluster_name FROM system.local";
        let mut body = Vec::new();
        body.extend_from_slice(&(query.len() as u32).to_be_bytes());
        body.extend_from_slice(query);
        body.extend_from_slice(&[0x00, 0x01]); // consistency LOCAL_ONE
        body.push(0x00); // query flags: none

        // What the driver puts on the wire: compressed per segment, envelope
        // flag 0x01 left set.
        let header = FrameHeader {
            version: 0x05,
            flags: COMPRESSION_FLAG,
            stream_id: 42,
            opcode: Opcode::Query,
            length: body.len() as u32,
        };
        let mut buf = BytesMut::new();
        encode_v5_message_compressed(&header, &body, Some(Compression::Lz4), &mut buf);

        let mut decoder = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        decoder.set_compression(Compression::Lz4);
        decoder.enable_v5_framing();

        let frame = decoder
            .decode(&mut buf)
            .expect("v5 envelope carrying the deprecated 0x01 flag must decode, not re-decompress");
        let frame = frame.expect("the whole message is buffered");
        assert_eq!(
            &frame.body[..],
            &body[..],
            "the body must be the plaintext the driver encoded, not a failed LZ4 decode of it"
        );

        // The query text survives intact, which is what `SELECT cluster_name
        // FROM system.local` returns a row for.
        let mut cursor = frame.body.as_ref();
        assert_eq!(cursor.get_u32() as usize, query.len());
        assert_eq!(&cursor[..query.len()], &query[..]);
    }

    /// The converse, so the fix cannot be "ignore the flag everywhere": v4 has
    /// no framing layer, so there the per-envelope flag is the ONLY compression
    /// signal and must still be honoured.
    #[test]
    fn a_v4_envelope_still_honours_the_compression_flag() {
        let body = b"v4 envelope body that compresses to nothing much at all";
        let compressed = compress_lz4(body);

        let header = FrameHeader {
            version: 0x04,
            flags: COMPRESSION_FLAG,
            stream_id: 3,
            opcode: Opcode::Query,
            length: compressed.len() as u32,
        };
        let mut buf = BytesMut::new();
        header.encode(&mut buf);
        buf.put_slice(&compressed);

        let mut decoder = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        decoder.set_compression(Compression::Lz4);

        let frame = decoder
            .decode(&mut buf)
            .unwrap()
            .expect("complete v4 frame");
        assert_eq!(
            &frame.body[..],
            &body[..],
            "v4 must still decompress when the envelope flag is set"
        );
    }

    /// Healthcheck connections (e.g. `echo > /dev/tcp/host/9042`) send a few
    /// bytes and close.  The default `decode_eof` reports "bytes remaining on
    /// stream" for partial data — override to silently discard incomplete
    /// frames on EOF instead of spamming logs with errors.
    #[test]
    fn partial_frame_on_eof_returns_none() {
        let mut decoder = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        // Simulate a healthcheck that sends a newline then closes.
        let mut buf = BytesMut::from(&b"\n"[..]);
        // decode_eof is called when the stream hits EOF with data in the buffer.
        let result = decoder.decode_eof(&mut buf);
        assert!(
            result.is_ok(),
            "partial frame on EOF should not error, got: {:?}",
            result.err()
        );
        assert!(
            result.unwrap().is_none(),
            "partial frame on EOF should return None"
        );
    }

    /// Empty buffer on EOF should cleanly return None.
    #[test]
    fn empty_buffer_on_eof_returns_none() {
        let mut decoder = CqlCodec::new(DEFAULT_MAX_FRAME_SIZE);
        let mut buf = BytesMut::new();
        let result = decoder.decode_eof(&mut buf);
        assert!(result.is_ok());
        assert!(result.unwrap().is_none());
    }

    /// The staging form `encode_v5_frame` used before it wrote in place: build
    /// the whole envelope, then append it as one self-contained frame. Kept
    /// **only** as a test oracle so the in-place writer is pinned to
    /// byte-identical output.
    fn legacy_encode_v5_frame(envelope_header: &FrameHeader, body: &[u8], dst: &mut BytesMut) {
        let payload_len = HEADER_SIZE + body.len();
        if payload_len <= V5_MAX_PAYLOAD {
            let mut envelope = BytesMut::with_capacity(payload_len);
            envelope_header.encode(&mut envelope);
            envelope.put_slice(body);
            put_v5_frame(&envelope, true, dst);
            return;
        }
        let mut envelope = BytesMut::with_capacity(payload_len);
        envelope_header.encode(&mut envelope);
        envelope.put_slice(body);
        for slice in envelope.chunks(V5_MAX_PAYLOAD) {
            put_v5_frame(slice, false, dst);
        }
    }

    fn v5_header(opcode: Opcode, length: u32) -> FrameHeader {
        FrameHeader {
            version: 0x05,
            flags: 0,
            stream_id: 7,
            opcode,
            length,
        }
    }

    /// I-2: the in-place writer must produce byte-identical frames to the
    /// staging writer it replaced — header bits, CRC24, payload and CRC32.
    #[test]
    fn encode_v5_frame_is_byte_identical_to_the_staging_writer() {
        let bodies: Vec<Vec<u8>> = vec![
            vec![],
            vec![1],
            b"a short result body".to_vec(),
            // Spans the 16 KiB and 64 KiB region so the crc32 fast paths are hit.
            (0..20_000u32).map(|i| (i % 251) as u8).collect(),
            vec![0xAB; 100_000],
        ];
        for body in bodies {
            for opcode in [Opcode::Result, Opcode::Error, Opcode::Ready] {
                let header = v5_header(opcode, body.len() as u32);
                let mut got = BytesMut::new();
                encode_v5_frame(&header, &body, &mut got);
                let mut want = BytesMut::new();
                legacy_encode_v5_frame(&header, &body, &mut want);
                assert_eq!(
                    got.as_ref(),
                    want.as_ref(),
                    "encode_v5_frame diverged for {} body bytes, opcode {opcode:?}",
                    body.len()
                );
            }
        }
    }

    /// The frame is appended, not written at offset 0: `dst` may already hold
    /// earlier frames on the same connection, and the header/CRC patches are
    /// index-based.
    #[test]
    fn encode_v5_frame_appends_at_a_nonzero_offset() {
        let header = v5_header(Opcode::Result, 5);
        let mut dst = BytesMut::from(&b"earlier"[..]);
        let prefix_len = dst.len();
        encode_v5_frame(&header, b"hello", &mut dst);

        let mut expected_tail = BytesMut::new();
        legacy_encode_v5_frame(&header, b"hello", &mut expected_tail);

        assert_eq!(&dst[..prefix_len], b"earlier");
        assert_eq!(&dst[prefix_len..], expected_tail.as_ref());
    }

    /// The oversize branch stays on the staging form; pin it so a later
    /// "cleanup" cannot silently change the segmented framing.
    #[test]
    fn encode_v5_frame_oversize_matches_the_staging_writer() {
        let body = vec![0x5A; V5_MAX_PAYLOAD + 4096];
        let header = v5_header(Opcode::Result, body.len() as u32);
        let mut got = BytesMut::new();
        encode_v5_frame(&header, &body, &mut got);
        let mut want = BytesMut::new();
        legacy_encode_v5_frame(&header, &body, &mut want);
        assert_eq!(got.as_ref(), want.as_ref());
        // More than one slice, none of them self-contained.
        let frames = split_v5_frames(&got);
        assert!(frames.len() > 1, "oversize envelope must segment");
        assert!(
            frames.iter().all(|(_, self_contained)| !self_contained),
            "every slice of an oversize envelope carries isSelfContained=0"
        );
    }
}

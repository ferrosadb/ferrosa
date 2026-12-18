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

use std::fmt;

/// Errors produced by the ferrosa-net transport layer.
///
/// One pointer wide: the payload is a boxed [`NetErrorKind`], so every
/// internode `Result<T, NetError>` with a register-sized `T` is returned in
/// registers rather than through a hidden out-pointer. Match on
/// [`NetError::kind`]; build with the variant-named constructors
/// (`NetError::Timeout(msg)`), the unit-variant constructors
/// (`NetError::reconnecting()`) or `NetErrorKind::X { .. }.into()`.
pub struct NetError(Box<NetErrorKind>);

/// What went wrong in the transport layer; the payload of a [`NetError`].
#[derive(Debug)]
#[non_exhaustive]
pub enum NetErrorKind {
    /// Frame body exceeds MAX_FRAME_BODY_SIZE.
    FrameTooLarge { size: u32, max: u32 },
    /// Unknown message type byte.
    UnknownMessageType(u8),
    /// Invalid lane value (must be 0–2).
    InvalidLane(u8),
    /// Handshake failed (cluster name mismatch, PSK invalid, etc.).
    HandshakeFailed(String),
    /// Connection timed out (per-lane or handshake).
    Timeout(String),
    /// Peer suspected dead (heartbeat timeout).
    PeerSuspected(uuid::Uuid),
    /// Protocol violation (corrupt frame, unexpected state).
    Protocol(String),
    /// Maximum connections reached.
    Overloaded,
    /// I/O error from the transport layer.
    Io(std::io::Error),
    /// Lane is currently reconnecting; request cannot be served.
    Reconnecting,
    /// The lane actor has exited, so its command channel is closed (or the
    /// actor dropped the reply). This happens when a peer's pool was retired
    /// (connection replaced or peer removed) while a caller still held it.
    /// It is NOT reconnect exhaustion: exhausted lanes go `Dormant`, keep
    /// probing, and answer with [`NetErrorKind::Reconnecting`]. Callers holding a
    /// pool should re-resolve the peer's current pool rather than retry this one.
    LaneShutdown,
    /// Server failed during startup (e.g. bind notification could not be
    /// delivered to the caller because the receiver was dropped before the
    /// listener bound). Carries a human-readable cause for the operator.
    StartupFailed(String),
    /// The peer received the request but answered with an error-reply frame:
    /// its handler panicked, or the request or response could not be
    /// encoded/decoded. The request was not served; whether it had side
    /// effects before failing is unknown, as with a timeout.
    RemoteHandlerFailed {
        msg_type: crate::codec::MsgType,
        kind: crate::rpc::error_reply::RemoteFailureKind,
        detail: String,
    },
}

impl NetError {
    /// The error's payload, for matching.
    pub fn kind(&self) -> &NetErrorKind {
        &self.0
    }

    /// Take the payload by value.
    pub fn into_kind(self) -> NetErrorKind {
        *self.0
    }

    /// [`NetErrorKind::Overloaded`].
    pub fn overloaded() -> Self {
        NetErrorKind::Overloaded.into()
    }

    /// [`NetErrorKind::Reconnecting`].
    pub fn reconnecting() -> Self {
        NetErrorKind::Reconnecting.into()
    }

    /// [`NetErrorKind::LaneShutdown`].
    pub fn lane_shutdown() -> Self {
        NetErrorKind::LaneShutdown.into()
    }
}

/// Constructors named after the [`NetErrorKind`] tuple variants they build,
/// so `NetError::Timeout(msg)` and `.map_err(NetError::Protocol)` read as they
/// did when `NetError` was the enum. The names break the snake-case
/// convention on purpose; that keeps hundreds of construction sites unchanged.
#[allow(non_snake_case)]
impl NetError {
    pub fn UnknownMessageType(t: u8) -> Self {
        NetErrorKind::UnknownMessageType(t).into()
    }
    pub fn InvalidLane(lane: u8) -> Self {
        NetErrorKind::InvalidLane(lane).into()
    }
    pub fn HandshakeFailed(msg: String) -> Self {
        NetErrorKind::HandshakeFailed(msg).into()
    }
    pub fn Timeout(msg: String) -> Self {
        NetErrorKind::Timeout(msg).into()
    }
    pub fn PeerSuspected(id: uuid::Uuid) -> Self {
        NetErrorKind::PeerSuspected(id).into()
    }
    pub fn Protocol(msg: String) -> Self {
        NetErrorKind::Protocol(msg).into()
    }
    pub fn Io(err: std::io::Error) -> Self {
        NetErrorKind::Io(err).into()
    }
    pub fn StartupFailed(msg: String) -> Self {
        NetErrorKind::StartupFailed(msg).into()
    }
}

impl From<NetErrorKind> for NetError {
    fn from(kind: NetErrorKind) -> Self {
        Self(Box::new(kind))
    }
}

/// Prints the payload, exactly as `{:?}` did before it was boxed.
impl fmt::Debug for NetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&*self.0, f)
    }
}

impl fmt::Display for NetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&*self.0, f)
    }
}

impl fmt::Display for NetErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FrameTooLarge { size, max } => {
                write!(f, "frame body too large: {size} bytes (max {max})")
            }
            Self::UnknownMessageType(t) => write!(f, "unknown message type: 0x{t:02x}"),
            Self::InvalidLane(l) => write!(f, "invalid lane: {l} (expected 0-2)"),
            Self::HandshakeFailed(msg) => write!(f, "handshake failed: {msg}"),
            Self::Timeout(msg) => write!(f, "timeout: {msg}"),
            Self::PeerSuspected(id) => write!(f, "peer suspected dead: {id}"),
            Self::Protocol(msg) => write!(f, "protocol error: {msg}"),
            Self::Overloaded => write!(f, "max internode connections reached"),
            Self::Io(e) => write!(f, "I/O error: {e}"),
            Self::Reconnecting => write!(f, "lane is reconnecting; retry later"),
            Self::LaneShutdown => {
                write!(f, "lane actor shut down (connection replaced or closed)")
            }
            Self::StartupFailed(msg) => write!(f, "startup failed: {msg}"),
            Self::RemoteHandlerFailed {
                msg_type,
                kind,
                detail,
            } => write!(f, "peer failed to handle {msg_type:?}: {kind}: {detail}"),
        }
    }
}

/// Return an operator-facing diagnostic string for a `bind()` failure.
///
/// Decorates the raw I/O error with information about *why* the bind
/// might have failed and what to do about it. The macOS-specific path
/// covers BUG-001: port 7000 (the historical Cassandra default and the
/// previous ferrosa default) is reserved by macOS ControlCenter on
/// all modern macOS versions, producing an opaque `EADDRINUSE`.
pub fn bind_failure_diagnostic(addr: &std::net::SocketAddr, err: &std::io::Error) -> String {
    let kind = err.kind();
    let is_in_use = kind == std::io::ErrorKind::AddrInUse;
    let port = addr.port();
    if is_in_use && port == 7000 && cfg!(target_os = "macos") {
        return format!(
            "failed to bind internode port {addr}: address in use. On macOS, port 7000 \
             is reserved by ControlCenter. Set FERROSA_INTERNODE_BIND to a high port \
             (e.g. 127.0.0.1:17000) or change [internode] bind in ferrosa.toml. \
             Underlying error: {err}"
        );
    }
    if is_in_use {
        return format!(
            "failed to bind {addr}: address in use. Another process is already listening \
             on this port. Underlying error: {err}"
        );
    }
    format!("failed to bind {addr}: {err}")
}

impl std::error::Error for NetError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self.kind() {
            NetErrorKind::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for NetError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

pub type Result<T> = std::result::Result<T, NetError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_display_messages() {
        let e: NetError = NetErrorKind::FrameTooLarge {
            size: 1000,
            max: 500,
        }
        .into();
        assert!(e.to_string().contains("1000"));
        assert!(e.to_string().contains("500"));

        let e = NetError::InvalidLane(5);
        assert!(e.to_string().contains("5"));

        let e = NetError::overloaded();
        assert!(e.to_string().contains("max internode connections"));
    }

    /// Golden: every variant's exact Display text, so a change to the type's
    /// layout cannot change a log line or a message a peer or operator sees.
    #[test]
    fn display_golden() {
        use crate::codec::MsgType;
        use crate::rpc::error_reply::RemoteFailureKind;
        let id = uuid::Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef);
        let cases: Vec<(NetError, &str)> = vec![
            (
                NetErrorKind::FrameTooLarge { size: 9, max: 8 }.into(),
                "frame body too large: 9 bytes (max 8)",
            ),
            (
                NetError::UnknownMessageType(0x1f),
                "unknown message type: 0x1f",
            ),
            (NetError::InvalidLane(7), "invalid lane: 7 (expected 0-2)"),
            (
                NetError::HandshakeFailed("psk".into()),
                "handshake failed: psk",
            ),
            (NetError::Timeout("lane 1".into()), "timeout: lane 1"),
            (
                NetError::PeerSuspected(id),
                "peer suspected dead: 01234567-89ab-cdef-0123-456789abcdef",
            ),
            (NetError::Protocol("bad".into()), "protocol error: bad"),
            (NetError::overloaded(), "max internode connections reached"),
            (
                NetError::Io(std::io::Error::other("disk")),
                "I/O error: disk",
            ),
            (
                NetError::reconnecting(),
                "lane is reconnecting; retry later",
            ),
            (
                NetError::lane_shutdown(),
                "lane actor shut down (connection replaced or closed)",
            ),
            (
                NetError::StartupFailed("bind".into()),
                "startup failed: bind",
            ),
            (
                NetErrorKind::RemoteHandlerFailed {
                    msg_type: MsgType::Ping,
                    kind: RemoteFailureKind::HandlerPanicked,
                    detail: "boom".into(),
                }
                .into(),
                "peer failed to handle Ping: handler_panicked: boom",
            ),
        ];
        for (err, expected) in cases {
            assert_eq!(err.to_string(), expected, "{err:?}");
        }
    }

    /// Hot-path size guard. `NetError` is one pointer, so `Result<(), _>`
    /// uses the Box's non-null niche, and a `Result` with a register-sized
    /// `Ok` fits the two return registers (x86_64 RAX/RDX, aarch64 x0/x1)
    /// instead of going through a hidden out-pointer.
    #[test]
    fn net_error_is_small() {
        use std::mem::size_of;
        use std::result::Result;
        assert_eq!(size_of::<NetError>(), 8);
        assert_eq!(size_of::<Result<(), NetError>>(), 8);
        assert!(size_of::<Result<u64, NetError>>() <= 16);
        assert!(size_of::<Result<std::sync::Arc<()>, NetError>>() <= 16);
        assert!(size_of::<Result<bool, NetError>>() <= 16);
    }

    #[test]
    fn io_error_conversion() {
        let io_err = std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "refused");
        let net_err: NetError = io_err.into();
        assert!(matches!(net_err.kind(), NetErrorKind::Io(_)));
    }

    /// BUG-001: on macOS, an EADDRINUSE on port 7000 must specifically name
    /// ControlCenter and tell the operator what to set.
    #[cfg(target_os = "macos")]
    #[test]
    fn bind_diagnostic_macos_port_7000_names_controlcenter() {
        let addr: std::net::SocketAddr = "127.0.0.1:7000".parse().unwrap();
        let err = std::io::Error::from(std::io::ErrorKind::AddrInUse);
        let msg = bind_failure_diagnostic(&addr, &err);
        assert!(msg.contains("ControlCenter"), "msg: {msg}");
        assert!(msg.contains("FERROSA_INTERNODE_BIND"), "msg: {msg}");
        assert!(msg.contains("17000"), "msg: {msg}");
    }

    /// Other ports getting EADDRINUSE — generic helpful message, no
    /// macOS-specific reference.
    #[test]
    fn bind_diagnostic_other_port_in_use_is_generic() {
        let addr: std::net::SocketAddr = "127.0.0.1:9999".parse().unwrap();
        let err = std::io::Error::from(std::io::ErrorKind::AddrInUse);
        let msg = bind_failure_diagnostic(&addr, &err);
        assert!(msg.contains("9999"), "msg: {msg}");
        assert!(msg.contains("address in use"), "msg: {msg}");
        assert!(!msg.contains("ControlCenter"), "msg: {msg}");
    }

    /// Non-bind errors (e.g. permission denied) pass through with the address.
    #[test]
    fn bind_diagnostic_other_error_kinds_pass_through() {
        let addr: std::net::SocketAddr = "127.0.0.1:80".parse().unwrap();
        let err = std::io::Error::from(std::io::ErrorKind::PermissionDenied);
        let msg = bind_failure_diagnostic(&addr, &err);
        assert!(msg.contains("127.0.0.1:80"), "msg: {msg}");
        assert!(!msg.contains("ControlCenter"), "msg: {msg}");
    }
}

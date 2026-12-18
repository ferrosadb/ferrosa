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

//! Dead-peer detection for internode TCP sockets.
//!
//! A peer that vanishes without closing its end (power loss, a partition, a
//! dropped NAT entry) sends no FIN and no RST, so neither a read nor an idle
//! socket ever reports it. Two kernel timers cover the two cases:
//!
//! - **Keepalive** closes an *idle* connection: after [`KEEPALIVE_IDLE`]
//!   without traffic the kernel probes every [`KEEPALIVE_INTERVAL`] and gives
//!   up after [`KEEPALIVE_PROBES`] unanswered probes, about a minute in all.
//! - **`TCP_USER_TIMEOUT`** (Linux) closes a connection with *unacknowledged
//!   sent data* after [`UNACKED_SEND_DEADLINE`], where the default
//!   retransmission limit is about 15 minutes.
//!
//! Either timer surfaces as an I/O error on the socket, which the existing
//! read and write loops already treat as a closed connection and log.
//!
//! Both ends apply this: the dialing side also has the lane health probe
//! (`lane_actor`), but the accepting side has nothing else — without these
//! timers a silently dead peer leaks the accepted socket and its tasks.

use std::io;
use std::time::Duration;

use socket2::{SockRef, TcpKeepalive};
use tokio::net::TcpStream;

/// Idle time before the first keepalive probe.
pub const KEEPALIVE_IDLE: Duration = Duration::from_secs(30);
/// Gap between keepalive probes.
pub const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
/// Unanswered probes before the kernel closes the connection.
pub const KEEPALIVE_PROBES: u32 = 3;
/// How long sent data may stay unacknowledged before the kernel closes the
/// connection (Linux `TCP_USER_TIMEOUT`).
pub const UNACKED_SEND_DEADLINE: Duration = Duration::from_secs(30);

/// Arm keepalive and, on Linux, the unacknowledged-send deadline.
///
/// # Errors
/// The socket refused an option. The connection still carries traffic; the
/// caller logs it, because without the option a silent peer is not detected.
pub(crate) fn arm_dead_peer_detection(stream: &TcpStream) -> io::Result<()> {
    let socket = SockRef::from(stream);
    let tunables = crate::tunables::net_tunables();
    let keepalive = TcpKeepalive::new()
        .with_time(tunables.keepalive_idle)
        .with_interval(tunables.keepalive_interval)
        .with_retries(tunables.keepalive_probes);
    socket.set_tcp_keepalive(&keepalive)?;
    #[cfg(target_os = "linux")]
    socket.set_tcp_user_timeout(Some(tunables.unacked_send_deadline))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn connected_pair() -> (TcpStream, TcpStream) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let dial = tokio::spawn(TcpStream::connect(addr));
        let (accepted, _) = listener.accept().await.unwrap();
        (dial.await.unwrap().unwrap(), accepted)
    }

    /// Control for the armed case: a socket nobody armed has no keepalive, so
    /// the assertions below are about what `arm_dead_peer_detection` did.
    #[tokio::test]
    async fn an_unarmed_socket_has_no_keepalive() {
        let (_dialed, accepted) = connected_pair().await;
        assert!(!SockRef::from(&accepted).keepalive().unwrap());
    }

    #[tokio::test]
    async fn an_armed_socket_probes_an_idle_peer_and_bounds_unacked_sends() {
        let (_dialed, accepted) = connected_pair().await;
        arm_dead_peer_detection(&accepted).expect("arm the accepted socket");
        let socket = SockRef::from(&accepted);
        assert!(socket.keepalive().unwrap());
        assert_eq!(socket.tcp_keepalive_time().unwrap(), KEEPALIVE_IDLE);
        assert_eq!(socket.tcp_keepalive_interval().unwrap(), KEEPALIVE_INTERVAL);
        assert_eq!(socket.tcp_keepalive_retries().unwrap(), KEEPALIVE_PROBES);
        #[cfg(target_os = "linux")]
        assert_eq!(
            socket.tcp_user_timeout().unwrap(),
            Some(UNACKED_SEND_DEADLINE)
        );
    }
}

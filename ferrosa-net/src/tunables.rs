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

//! Module: Operator-tunable internode socket numbers (write batching, read room, dead-peer timers).
//! Correctness: Every value is read once, strictly; a malformed value is an error naming its variable, never a default. Defaults equal the former constants.
//! Last revised: 2026-12-10
//! Last changed: Added so the numbers can be set from `[internode]` in the server TOML without a rebuild.

use std::sync::OnceLock;
use std::time::Duration;

use ferrosa_common::tunable::{env_text, or_die, resolve_num_in};

/// Frames per socket write.
pub const WRITE_BATCH_MAX_FRAMES_ENV: &str = "FERROSA_NET_WRITE_BATCH_MAX_FRAMES";
/// Bytes buffered before a socket write.
pub const WRITE_BATCH_MAX_BYTES_ENV: &str = "FERROSA_NET_WRITE_BATCH_MAX_BYTES";
/// Room a socket read buffer is refilled to.
pub const READ_CHUNK_BYTES_ENV: &str = "FERROSA_NET_READ_CHUNK_BYTES";
/// Least room offered to a socket read; defaults to a quarter of the chunk.
pub const MIN_READ_ROOM_BYTES_ENV: &str = "FERROSA_NET_MIN_READ_ROOM_BYTES";
/// Idle seconds before the first keepalive probe.
pub const KEEPALIVE_IDLE_SECS_ENV: &str = "FERROSA_NET_KEEPALIVE_IDLE_SECS";
/// Seconds between keepalive probes.
pub const KEEPALIVE_INTERVAL_SECS_ENV: &str = "FERROSA_NET_KEEPALIVE_INTERVAL_SECS";
/// Unanswered probes before the kernel closes the connection.
pub const KEEPALIVE_PROBES_ENV: &str = "FERROSA_NET_KEEPALIVE_PROBES";
/// Seconds sent data may stay unacknowledged (Linux `TCP_USER_TIMEOUT`).
pub const UNACKED_SEND_DEADLINE_SECS_ENV: &str = "FERROSA_NET_UNACKED_SEND_DEADLINE_SECS";

/// The resolved internode socket numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NetTunables {
    pub write_batch_max_frames: usize,
    pub write_batch_max_bytes: usize,
    pub read_chunk: usize,
    pub min_read_room: usize,
    pub keepalive_idle: Duration,
    pub keepalive_interval: Duration,
    pub keepalive_probes: u32,
    pub unacked_send_deadline: Duration,
}

impl Default for NetTunables {
    fn default() -> Self {
        Self {
            write_batch_max_frames: crate::rpc::write_batch::MAX_COALESCED_FRAMES,
            write_batch_max_bytes: crate::rpc::write_batch::MAX_COALESCED_BYTES,
            read_chunk: crate::codec::READ_CHUNK,
            min_read_room: crate::codec::MIN_READ_ROOM,
            keepalive_idle: crate::rpc::liveness::KEEPALIVE_IDLE,
            keepalive_interval: crate::rpc::liveness::KEEPALIVE_INTERVAL,
            keepalive_probes: crate::rpc::liveness::KEEPALIVE_PROBES,
            unacked_send_deadline: crate::rpc::liveness::UNACKED_SEND_DEADLINE,
        }
    }
}

impl NetTunables {
    /// Resolve from a lookup of variable name to its text (`None` or blank is
    /// unset). Pure.
    ///
    /// # Errors
    /// A value is malformed or out of range, or `min_read_room` exceeds
    /// `read_chunk`; the message names the variable.
    pub fn resolve(get: &dyn Fn(&str) -> Result<Option<String>, String>) -> Result<Self, String> {
        let d = Self::default();
        let num = |name: &str, default: u64, min: u64, max: u64| {
            resolve_num_in(name, get(name)?.as_deref(), default, min, max)
        };
        let read_chunk = num(READ_CHUNK_BYTES_ENV, d.read_chunk as u64, 1024, 1 << 24)? as usize;
        // An explicit chunk with no explicit room keeps the quarter ratio.
        let room_default = if get(READ_CHUNK_BYTES_ENV)?.is_some_and(|v| !v.trim().is_empty()) {
            (read_chunk / 4) as u64
        } else {
            d.min_read_room as u64
        };
        let min_read_room = num(MIN_READ_ROOM_BYTES_ENV, room_default, 1, read_chunk as u64)?;
        let secs = |name: &str, default: Duration, max: u64| {
            num(name, default.as_secs(), 1, max).map(Duration::from_secs)
        };
        Ok(Self {
            write_batch_max_frames: num(
                WRITE_BATCH_MAX_FRAMES_ENV,
                d.write_batch_max_frames as u64,
                1,
                4096,
            )? as usize,
            write_batch_max_bytes: num(
                WRITE_BATCH_MAX_BYTES_ENV,
                d.write_batch_max_bytes as u64,
                1024,
                1 << 26,
            )? as usize,
            read_chunk,
            min_read_room: min_read_room as usize,
            keepalive_idle: secs(KEEPALIVE_IDLE_SECS_ENV, d.keepalive_idle, 86_400)?,
            keepalive_interval: secs(KEEPALIVE_INTERVAL_SECS_ENV, d.keepalive_interval, 3_600)?,
            keepalive_probes: num(KEEPALIVE_PROBES_ENV, u64::from(d.keepalive_probes), 1, 100)?
                as u32,
            unacked_send_deadline: secs(
                UNACKED_SEND_DEADLINE_SECS_ENV,
                d.unacked_send_deadline,
                86_400,
            )?,
        })
    }

    /// Resolve from the process environment.
    ///
    /// # Errors
    /// See [`Self::resolve`].
    pub fn try_from_env() -> Result<Self, String> {
        Self::resolve(&env_text)
    }
}

/// The process-wide internode socket numbers, read from the environment once.
///
/// # Panics
/// A variable is malformed and [`validate_env`] was not run at startup; the
/// message names the variable.
pub fn net_tunables() -> &'static NetTunables {
    static TUNABLES: OnceLock<NetTunables> = OnceLock::new();
    TUNABLES.get_or_init(|| or_die(NetTunables::try_from_env()))
}

/// Check the environment once at startup so a typo is a clean error.
///
/// # Errors
/// A variable is malformed; the message names it.
pub fn validate_env() -> Result<(), String> {
    NetTunables::try_from_env().map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn resolve(pairs: &[(&str, &str)]) -> Result<NetTunables, String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        NetTunables::resolve(&|name| Ok(map.get(name).cloned()))
    }

    #[test]
    fn nothing_set_keeps_every_historical_default() {
        let t = resolve(&[]).unwrap();
        assert_eq!(t.write_batch_max_frames, 64);
        assert_eq!(t.write_batch_max_bytes, 64 * 1024);
        assert_eq!(t.read_chunk, 64 * 1024);
        assert_eq!(t.min_read_room, 16 * 1024);
        assert_eq!(t.keepalive_idle, Duration::from_secs(30));
        assert_eq!(t.keepalive_interval, Duration::from_secs(10));
        assert_eq!(t.keepalive_probes, 3);
        assert_eq!(t.unacked_send_deadline, Duration::from_secs(30));
    }

    #[test]
    fn each_variable_sets_its_own_number() {
        let t = resolve(&[
            (WRITE_BATCH_MAX_FRAMES_ENV, "32"),
            (WRITE_BATCH_MAX_BYTES_ENV, "32768"),
            (READ_CHUNK_BYTES_ENV, "131072"),
            (MIN_READ_ROOM_BYTES_ENV, "8192"),
            (KEEPALIVE_IDLE_SECS_ENV, "20"),
            (KEEPALIVE_INTERVAL_SECS_ENV, "5"),
            (KEEPALIVE_PROBES_ENV, "4"),
            (UNACKED_SEND_DEADLINE_SECS_ENV, "45"),
        ])
        .unwrap();
        assert_eq!(t.write_batch_max_frames, 32);
        assert_eq!(t.write_batch_max_bytes, 32768);
        assert_eq!(t.read_chunk, 131072);
        assert_eq!(t.min_read_room, 8192);
        assert_eq!(t.keepalive_idle, Duration::from_secs(20));
        assert_eq!(t.keepalive_interval, Duration::from_secs(5));
        assert_eq!(t.keepalive_probes, 4);
        assert_eq!(t.unacked_send_deadline, Duration::from_secs(45));
    }

    #[test]
    fn a_larger_chunk_alone_keeps_the_quarter_room_ratio() {
        let t = resolve(&[(READ_CHUNK_BYTES_ENV, "131072")]).unwrap();
        assert_eq!(t.min_read_room, 32768);
    }

    #[test]
    fn a_malformed_value_is_an_error_naming_its_variable() {
        for name in [
            WRITE_BATCH_MAX_FRAMES_ENV,
            WRITE_BATCH_MAX_BYTES_ENV,
            READ_CHUNK_BYTES_ENV,
            MIN_READ_ROOM_BYTES_ENV,
            KEEPALIVE_IDLE_SECS_ENV,
            KEEPALIVE_INTERVAL_SECS_ENV,
            KEEPALIVE_PROBES_ENV,
            UNACKED_SEND_DEADLINE_SECS_ENV,
        ] {
            for bad in ["lots", "-1", "1.5", "0"] {
                let err = resolve(&[(name, bad)]).unwrap_err();
                assert!(err.contains(name), "{name}={bad}: {err}");
            }
        }
    }

    #[test]
    fn room_larger_than_the_chunk_is_refused() {
        let err = resolve(&[(MIN_READ_ROOM_BYTES_ENV, "100000")]).unwrap_err();
        assert!(err.contains(MIN_READ_ROOM_BYTES_ENV), "{err}");
    }
}

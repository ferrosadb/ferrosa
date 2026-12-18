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

//! Module: Operator-tunable CQL socket numbers (response write batching, read room).
//! Correctness: Every value is read once, strictly; a malformed value is an error naming its variable, never a default. Defaults equal the former constants.
//! Last revised: 2026-12-11
//! Last changed: Add `write_batch_yields`, the steps aside a response batch takes before its flush.

use std::sync::OnceLock;

use ferrosa_common::tunable::{env_text, or_die, resolve_num_in};

/// Responses encoded per socket write.
pub const WRITE_BATCH_MAX_RESPONSES_ENV: &str = "FERROSA_CQL_WRITE_BATCH_MAX_RESPONSES";
/// Response bytes buffered before a socket write.
pub const WRITE_BATCH_MAX_BYTES_ENV: &str = "FERROSA_CQL_WRITE_BATCH_MAX_BYTES";
/// Times a response batch lets its worker's queued tasks run before flushing.
pub const WRITE_BATCH_YIELDS_ENV: &str = "FERROSA_CQL_WRITE_BATCH_YIELDS";
/// Room a client connection's read buffer is refilled to.
pub const READ_CHUNK_BYTES_ENV: &str = "FERROSA_CQL_READ_CHUNK_BYTES";
/// Least room offered to a socket read; defaults to a quarter of the chunk.
pub const MIN_READ_ROOM_BYTES_ENV: &str = "FERROSA_CQL_MIN_READ_ROOM_BYTES";

/// The resolved CQL socket numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CqlTunables {
    pub write_batch_max_responses: usize,
    pub write_batch_max_bytes: usize,
    pub write_batch_yields: usize,
    pub read_chunk: usize,
    pub min_read_room: usize,
}

impl Default for CqlTunables {
    fn default() -> Self {
        Self {
            write_batch_max_responses: crate::connection::MAX_COALESCED_RESPONSES,
            write_batch_max_bytes: crate::connection::MAX_COALESCED_RESPONSE_BYTES,
            write_batch_yields: crate::connection::COALESCE_YIELDS,
            read_chunk: crate::read_room::READ_CHUNK,
            min_read_room: crate::read_room::MIN_READ_ROOM,
        }
    }
}

impl CqlTunables {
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
        Ok(Self {
            write_batch_max_responses: num(
                WRITE_BATCH_MAX_RESPONSES_ENV,
                d.write_batch_max_responses as u64,
                1,
                4096,
            )? as usize,
            write_batch_max_bytes: num(
                WRITE_BATCH_MAX_BYTES_ENV,
                d.write_batch_max_bytes as u64,
                1024,
                1 << 26,
            )? as usize,
            write_batch_yields: num(WRITE_BATCH_YIELDS_ENV, d.write_batch_yields as u64, 0, 64)?
                as usize,
            read_chunk,
            min_read_room: min_read_room as usize,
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

/// The process-wide CQL socket numbers, read from the environment once.
///
/// # Panics
/// A variable is malformed and [`validate_env`] was not run at startup; the
/// message names the variable.
pub fn cql_tunables() -> &'static CqlTunables {
    static TUNABLES: OnceLock<CqlTunables> = OnceLock::new();
    TUNABLES.get_or_init(|| or_die(CqlTunables::try_from_env()))
}

/// Check the environment once at startup so a typo is a clean error.
///
/// # Errors
/// A variable is malformed; the message names it.
pub fn validate_env() -> Result<(), String> {
    CqlTunables::try_from_env().map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn resolve(pairs: &[(&str, &str)]) -> Result<CqlTunables, String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        CqlTunables::resolve(&|name| Ok(map.get(name).cloned()))
    }

    #[test]
    fn nothing_set_keeps_every_historical_default() {
        let t = resolve(&[]).unwrap();
        assert_eq!(t.write_batch_max_responses, 64);
        assert_eq!(t.write_batch_max_bytes, 64 * 1024);
        assert_eq!(t.write_batch_yields, 1);
        assert_eq!(t.read_chunk, 32 * 1024);
        assert_eq!(t.min_read_room, 8 * 1024);
    }

    #[test]
    fn each_variable_sets_its_own_number() {
        let t = resolve(&[
            (WRITE_BATCH_MAX_RESPONSES_ENV, "32"),
            (WRITE_BATCH_MAX_BYTES_ENV, "32768"),
            (WRITE_BATCH_YIELDS_ENV, "0"),
            (READ_CHUNK_BYTES_ENV, "65536"),
            (MIN_READ_ROOM_BYTES_ENV, "4096"),
        ])
        .unwrap();
        assert_eq!(t.write_batch_max_responses, 32);
        assert_eq!(t.write_batch_max_bytes, 32768);
        assert_eq!(t.write_batch_yields, 0);
        assert_eq!(t.read_chunk, 65536);
        assert_eq!(t.min_read_room, 4096);
        let t = resolve(&[(READ_CHUNK_BYTES_ENV, "65536")]).unwrap();
        assert_eq!(t.min_read_room, 16384);
    }

    #[test]
    fn a_malformed_value_is_an_error_naming_its_variable() {
        for name in [
            WRITE_BATCH_MAX_RESPONSES_ENV,
            WRITE_BATCH_MAX_BYTES_ENV,
            READ_CHUNK_BYTES_ENV,
            MIN_READ_ROOM_BYTES_ENV,
        ] {
            for bad in ["lots", "-1", "1.5", "0"] {
                let err = resolve(&[(name, bad)]).unwrap_err();
                assert!(err.contains(name), "{name}={bad}: {err}");
            }
        }
        assert!(resolve(&[(MIN_READ_ROOM_BYTES_ENV, "999999")]).is_err());
        for bad in ["lots", "-1", "1.5", "65"] {
            let err = resolve(&[(WRITE_BATCH_YIELDS_ENV, bad)]).unwrap_err();
            assert!(err.contains(WRITE_BATCH_YIELDS_ENV), "{bad}: {err}");
        }
    }
}

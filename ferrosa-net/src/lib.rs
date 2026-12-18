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

//! Internode transport, RPC service, and failure detection for Ferrosa.
//!
//! ferrosa-net owns the wire protocol, connection pool, and peer lifecycle.
//! ferrosa-cluster registers message handlers and reacts to peer events.

#![forbid(unsafe_code)]

pub mod accord_messages;
/// A counted in-memory data lane for `benches/` (feature `bench-support`).
#[cfg(feature = "bench-support")]
#[doc(hidden)]
pub mod bench_support;
pub mod codec;
pub mod config;
pub mod discovery;
pub mod error;
pub mod handshake;
pub mod idle_timeout;
pub mod lane_actor;
mod lane_direct;
pub mod lane_thread_pool;
pub mod message;
pub mod metrics;
pub mod peer;
pub mod pool;
pub mod protocol;
pub mod reconnect;
#[cfg(test)]
mod result_size_ratchets;
pub mod rpc;
pub mod skew;
pub mod stream_router;
pub mod task_pool;
pub mod tls;
pub mod tunables;

#[cfg(test)]
mod mem_net;
#[cfg(test)]
mod slow_retry_tests;

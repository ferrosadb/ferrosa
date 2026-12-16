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

//! Internode transport, RPC service, and failure detection for Ferrosa.
//!
//! ferrosa-net owns the wire protocol, connection pool, and peer lifecycle.
//! ferrosa-cluster registers message handlers and reacts to peer events.

#![forbid(unsafe_code)]

pub mod accord_messages;
pub mod codec;
pub mod config;
pub mod discovery;
pub mod error;
pub mod handshake;
pub mod idle_timeout;
pub mod lane_actor;
pub mod lane_thread_pool;
pub mod message;
pub mod metrics;
pub mod peer;
pub mod pool;
pub mod protocol;
pub mod reconnect;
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

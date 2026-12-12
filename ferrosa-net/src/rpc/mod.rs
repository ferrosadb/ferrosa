// ferrosa-net/src/rpc/mod.rs
pub mod client;
pub mod error_reply;
pub mod handler;
pub mod liveness;
pub mod server;
pub(crate) mod write_batch;

pub use handler::{HandlerOutcome, HandlerRegistry, PeerId, PingHandler, RpcHandler};
pub use server::InboundPeerCallback;

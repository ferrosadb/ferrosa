//! Result-size ratchets for internode RPC (forge task t_6e068600).
//!
//! `RpcClient::send` and `send_with_timeout` return
//! `Result<Message, NetError>`. `Message` is the `Ok` type and is far over
//! the 16-byte register-return line on its own; the error adds nothing to the
//! `Result`. Pinned so neither can grow it.

use std::mem::size_of;

use crate::error::{NetError, Result};
use crate::message::Message;

#[test]
fn rpc_send_is_pinned() {
    let message = size_of::<Message>();
    assert_eq!(size_of::<Result<Message>>(), message);
    assert!(message <= 192, "Message grew to {message} bytes");
    assert_eq!(size_of::<std::result::Result<(), NetError>>(), 8);
}

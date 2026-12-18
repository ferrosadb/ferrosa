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

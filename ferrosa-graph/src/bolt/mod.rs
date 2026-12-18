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

//! Bolt v5 wire protocol implementation for Neo4j driver compatibility.
//!
//! This module implements the Bolt protocol used by Neo4j drivers to
//! communicate with graph databases. It supports:
//!
//! - **PackStream** binary serialization ([`codec`])
//! - **Chunked framing** for message transport ([`codec`])
//! - **Bolt message types** for client/server communication ([`message`])
//! - **Version negotiation** handshake ([`handshake`])
//! - **Server** connection handler ([`server`])

pub mod codec;
pub mod handshake;
pub mod message;
pub mod server;

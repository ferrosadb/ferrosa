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

//! CQL native protocol v5 for Ferrosa.
//!
//! This crate implements the binary framing, type system, parser, query
//! routing, and TCP server for CQL protocol v5 — the client-facing
//! interface to the Ferrosa database.
//!
//! # Architecture
//!
//! Each TCP connection gets its own Tokio task. The task owns a
//! `Framed<TcpStream, CqlCodec>` for zero-copy frame encoding/decoding,
//! an `AuthContext` after authentication, and a reference to the shared
//! `ArcSwap<SchemaSnapshot>` for lock-free schema reads.
//!
//! All hot paths are lock-free: schema lookups use `ArcSwap::load()`,
//! prepared statement cache uses `moka` (W-TinyLFU), and storage
//! access goes through `Arc<StorageEngine>`.

pub mod accord_router;
pub mod ast;
pub mod auth;
pub mod bridge;
pub mod client;
pub mod clustering_read_order;
pub mod collection_cells;
pub mod connection;
pub mod duration;
pub mod error;
pub mod event;
pub mod fnf_gate;
pub mod frame;
mod hex;
mod json_dml;
pub mod lexer;
pub mod local_lwt;
pub mod lwt_condition;
pub mod observability;
pub mod paging;
pub mod param_cache;
pub mod parser;
pub mod planner;
pub mod prepared;
pub mod prometheus;
#[cfg(test)]
mod read_buffering_tests;
mod read_room;
pub mod request_metrics;
pub mod result;
pub mod result_cursor;
#[cfg(test)]
mod result_size_ratchets;
pub mod router;
mod scalar_projection;
pub mod server;
pub mod session;
pub mod subscribe;
pub mod table_options;
#[cfg(any(test, feature = "test-util"))]
pub mod test_util;
pub mod topology;
pub mod transaction_keys;
pub mod transaction_limits;
pub mod tunables;
pub mod txn_registry;
pub mod types;
pub mod virtual_tables;
pub mod wasm_aggregate;

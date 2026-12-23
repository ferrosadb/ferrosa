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

//! Postgres wire-protocol front-end for Ferrosa.
//!
//! This crate implements the Postgres frontend/backend protocol (v3) and the
//! connection/session state machine for a Postgres listener that shares
//! Ferrosa's storage, schema, and auth. CQL transaction coordination remains
//! on Accord outside this crate. It does **not** contain the relational query engine —
//! that lives in `ferrosa-sql`.
//!
//! Blueprint: `specs/proposed/postgres-frontend/`.
//!
//! The first implemented slice is the wire **codec** (`codec`) and message
//! **types** (`messages`) — the pure, infra-free foundation (harness layer H1)
//! that the connection state machine and SCRAM exchange build on.

// ferrosa-postgres is the Postgres wire front end, off the CQL request path; its BackendMessage/EncodeError results (40-48 B) are tracked on t_89e82938.
#![allow(clippy::result_large_err)]

pub mod advisory;
pub mod advisory_cluster;
pub(crate) mod authz;
pub mod catalog;
mod catalog_stream;
pub mod cluster_read;
pub mod codec;
pub mod connection;
pub mod copy_decode;
mod copy_stdin;
mod create_recovery;
pub mod ddl;
mod ddl_alter;
mod ddl_txn;
mod dml_general;
#[cfg(test)]
mod dml_general_tests;
pub mod extended;
pub mod handshake;
mod insert_defaults;
pub mod jsonb_wire;
mod lock;
pub mod messages;
mod mvcc;
pub mod notify;
mod numeric_wire;
mod pg_array;
mod pg_constraint;
mod pg_default;
mod pg_enum;
mod pg_extension;
pub mod pg_fk;
mod pg_index;
pub mod pg_key;
pub mod pg_types;
pub mod portal_limits;
pub mod procedural;
pub mod query;
pub(crate) mod result_stream;
mod row_change_codec;
pub mod scram;
mod serial_id;
mod serial_int4;
pub mod server;
mod settings;
mod simple_split;
pub mod storage_provider;
pub mod store;
mod txn_write_set;

mod accord_access;
pub mod autocommit_retry;

pub use cluster_read::{ClusterRangeRead, ClusterRead, RangeRead};
pub use connection::{ConnError, Connection, TlsPolicy};
pub use ddl::{ClusterDdl, DdlExecutor};
pub use handshake::{Handshake, HandshakeError, VerifierStore};
pub use store::SchemaVerifierStore;

pub use codec::{CodecError, MAX_MESSAGE_LEN};
pub use messages::{
    BackendMessage, FieldDescription, FrontendMessage, StartupFrame, StartupMessage,
    TransactionStatus,
};
pub use mvcc::{MvccManager, PgWrite};
pub use portal_limits::{PortalLimits, SuspendedPortals};
pub use scram::{ScramError, ScramServerFirst, ScramVerifier};
pub use server::{PgTls, QueryContext, NO_ROLES_REFUSAL};
pub use txn_write_set::TxnWriteSet;

pub use accord_access::AccordAccess;
mod synthetic_key;

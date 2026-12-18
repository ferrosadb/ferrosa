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

//! Shared types for the Ferrosa distributed database.
//!
//! This crate provides the low-level types used across all Ferrosa crates:
//! Token, PartitionKey, DecoratedKey, CellValue, DataType, CqlType,
//! CqlValue, and error types.
//!
//! Scalar CQL type descriptors ([`DataType`]) live here because they are
//! needed by column definitions across multiple crates below `ferrosa-cql`.
//! The full CQL type system ([`CqlType`], [`CqlValue`]) also lives here so
//! that `ferrosa-udf` can depend on them without pulling in `ferrosa-cql`.
//! Wire-format encoding/decoding for CQL values remains in `ferrosa-cql`.

#![forbid(unsafe_code)]

pub mod accord;
pub mod accord_deps;
pub mod cancel;
pub mod cell;
pub mod cell_bytes;
pub mod shared_text;
pub use shared_text::SharedText;
pub mod cell_ts;
/// Cluster formation lifecycle. Lives here, not in ferrosa-cluster, because
/// ferrosa-sim needs the same state machine and deliberately cannot depend on
/// ferrosa-cluster (openraft + sled + the network stack). Two hand-synchronised
/// copies is what let a bypass ship in one of them.
pub mod cluster_join;
pub mod clustering_order;
pub mod clustering_range;
pub mod complex_cell;
pub mod cql_type;
pub mod data_type;
pub mod deployment_mode;
pub mod error;
pub mod geometry;
pub mod hll;
pub mod key;
pub mod mem_probe;
pub mod murmur3;
pub mod mutation_id;
pub mod pooled_sequence;
pub mod read_scope;
pub mod reusable;
pub mod schema;
pub mod task_pool;
pub mod temporal;
pub mod timeuuid;
pub mod token;
pub mod tunable;

#[cfg(any(test, feature = "test-generators"))]
pub mod property_check;
#[cfg(feature = "test-generators")]
pub mod test_generators;

pub use accord::{
    AcceptedBallot, BallotGenerator, BallotNumber, HybridLogicalClock, PromisedBallot,
    Timestamp as AccordTimestamp, TxnId, TxnPhase, TxnState,
};
pub use cancel::{CancelReason, CancelToken, Cancelled};
pub use cell::{CellValue, Timestamp, NO_DELETION_TIME, NO_TIMESTAMP, NO_TTL};
pub use cell_bytes::{CellBytes, CellBytesMut, CellReadBuffer};
pub use cell_ts::{is_legacy_ns, normalize_cell_ts, LEGACY_NS_THRESHOLD};
pub use clustering_order::ClusteringComparator;
pub use clustering_range::{RowBound, RowRange};
pub use complex_cell::{
    accord_list_cell_path, list_path_element_seq, reconcile, reconcile_cmp,
    reconcile_cmp_with_values, reconcile_ref, CellPath, ComplexColumn, CounterCell, CounterShard,
    CounterShardId,
};
pub use cql_type::{jsonb_canonical_text, CqlType, CqlValue};
pub use data_type::DataType;
pub use error::{Error, ErrorKind, Result};
pub use ferrosa_jsonb::JsonbValue;
pub use geometry::{marshal_wkb, parse_wkb, Geometry};
pub use key::{DecoratedKey, PartitionKey};
pub use schema::{ColumnDefinition, TableSchema};
pub use token::Token;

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

//! Result-size ratchets for the cluster coordinator and replica paths
//! (forge task t_6e068600).
//!
//! A `Result` of 16 bytes or less comes back in registers; a larger one is
//! written through a hidden out-pointer. The coordinator functions are
//! `async`, so their signatures cannot be bound as fn pointers; each check
//! names the function and pins the `Result` type it declares.
//!
//! Functions whose `Ok` type alone is over 16 bytes are pinned at their
//! current size so they cannot grow.

use std::mem::size_of;
use std::sync::Arc;

use ferrosa_sstable::types::{Partition, Row};

use crate::coordinator::range_read_stream::ClusterPartitionStream;
use crate::error::Result;
use crate::write_path::PartitionResultStream;

/// `ClusterCoordinator::coordinate_write` (every replicated write) returns
/// `crate::error::Result<()>`; `WritePath::write` returns
/// `ferrosa_common::Result<()>`.
#[test]
fn coordinator_and_replica_writes_return_in_registers() {
    assert_eq!(size_of::<Result<()>>(), 8);
    assert_eq!(size_of::<ferrosa_common::Result<()>>(), 8);
}

/// Counts and stream constructors on the read path.
#[test]
fn coordinator_counts_and_streams_return_in_registers() {
    assert!(size_of::<Result<u64>>() <= 16);
    assert!(size_of::<Result<ClusterPartitionStream>>() <= 16);
    assert!(size_of::<ferrosa_common::Result<PartitionResultStream>>() <= 16);
}

/// Oversized `Ok` types on the read path, pinned at their current size:
/// `coordinate_read` (`Option<Vec<Arc<Row>>>`, 24), `coordinate_range_read`
/// (`Vec<Partition>`, 24) and `WritePath::pk_read` (`Option<Partition>`).
#[test]
fn coordinator_reads_are_pinned() {
    assert_eq!(size_of::<Result<Option<Vec<Arc<Row>>>>>(), 24);
    assert_eq!(size_of::<Result<Vec<Partition>>>(), 24);
    let partition = size_of::<Option<Partition>>();
    assert_eq!(
        size_of::<ferrosa_common::Result<Option<Partition>>>(),
        partition
    );
    assert!(
        partition <= 152,
        "Option<Partition> grew to {partition} bytes"
    );
}

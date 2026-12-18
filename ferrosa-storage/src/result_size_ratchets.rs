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

//! Result-size ratchets for the storage hot path (forge task t_6e068600).
//!
//! A `Result` of 16 bytes or less comes back in registers; a larger one is
//! written through a hidden out-pointer. Each check below binds a hot-path
//! function's real signature (a fn-pointer coercion fails to compile if the
//! signature changes) and pins the size of what it returns.
//!
//! Functions whose `Ok` type alone is over 16 bytes are pinned at their
//! current size so they cannot grow; shrinking them is census work, not a
//! property of the error type.

use std::mem::size_of;
use std::sync::Arc;

use ferrosa_common::key::DecoratedKey;
use ferrosa_sstable::types::{Partition, Row};

use crate::commitlog::{CommitLog, CommitLogPosition, TableId};
use crate::engine::StorageEngine;

/// `StorageEngine::write`: the local write on every CQL INSERT/UPDATE.
#[test]
fn storage_engine_write_returns_in_registers() {
    let _bind: fn(
        &StorageEngine,
        &TableId,
        &DecoratedKey,
        Arc<Row>,
        i64,
    ) -> ferrosa_common::Result<()> = StorageEngine::write;
    assert!(size_of::<ferrosa_common::Result<()>>() <= 16);
    assert_eq!(size_of::<ferrosa_common::Result<()>>(), 8);
}

/// `CommitLog::append_single_row`: one append per write. `CommitLogPosition`
/// is two `u64`s (16 bytes) with no niche, so the `Result` is 24: over the
/// line by its discriminant. Pinned so it cannot grow.
#[test]
fn commit_log_append_is_pinned() {
    let _bind: fn(
        &CommitLog,
        &TableId,
        &DecoratedKey,
        &Arc<Row>,
        i64,
    ) -> ferrosa_common::Result<CommitLogPosition> = CommitLog::append_single_row;
    assert_eq!(size_of::<CommitLogPosition>(), 16);
    assert_eq!(size_of::<ferrosa_common::Result<CommitLogPosition>>(), 24);
}

/// `StorageEngine::read_point`: the local point read. `Option<Partition>` is
/// the `Ok` type; the error adds nothing (the `Result` is the size of the
/// `Ok`), so only the `Partition` size can move it. Pinned so it cannot grow.
#[test]
fn storage_engine_read_point_is_pinned() {
    let ok = size_of::<Option<Partition>>();
    assert_eq!(size_of::<ferrosa_common::Result<Option<Partition>>>(), ok);
    assert!(ok <= 152, "Option<Partition> grew to {ok} bytes");
}

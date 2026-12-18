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

//! `ferrosa-view` — materialized-view core.
//!
//! Protocol-agnostic, I/O-free core for ferrosa materialized views:
//!
//! - [`metadata`] — [`ViewMetadata`], [`ViewKind`], [`ViewColumn`]: the
//!   schema-replicated description of a view.
//! - [`validate`] — [`validate_view_def`], the DDL validation rules shared by
//!   every frontend (CQL and the forthcoming Postgres frontend).
//! - [`delta`] — [`compute_view_delta`], the pure incremental-maintenance state
//!   machine the engine layer drives to keep a view consistent with its base.
//!
//! This crate is deliberately **pure**: it depends only on `ferrosa-schema` (and
//! leaves) and never on `ferrosa-storage`, `ferrosa-cluster` (Accord), or any
//! protocol frontend. Maintenance execution (the Accord-coordinated base+view
//! commit) lives in the engine layer and *consumes* this crate. See
//! `specs/materialized-views/dsm-coupling.md` and `dsm-proposed.md` for the
//! forbidden-edge rules this layering enforces.
#![forbid(unsafe_code)]

pub mod delta;
pub mod metadata;
pub mod validate;

pub use delta::{compute_view_delta, RowSnapshot, ViewDelta};
pub use metadata::{ColumnSource, ViewColumn, ViewKind, ViewMetadata, ViewPredicate};
pub use validate::{validate_view_def, ViewDefError};

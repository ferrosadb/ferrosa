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

//! Schema metadata types: keyspaces, columns, tables, indexes, functions, aggregates.

pub mod aggregate;
pub mod column;
pub mod function;
pub mod index;
pub mod keyspace;
pub mod table;
pub mod user_type;

pub use aggregate::UserAggregateMetadata;
pub use column::{ClusteringOrder, ColumnKind, ColumnMask, ColumnMetadata};
pub use function::UserFunctionMetadata;
pub use index::IndexMetadata;
pub use keyspace::{KeyspaceMetadata, KeyspaceUpdates, ReplicationParams};
pub use table::{CachingParams, TableFlag, TableMetadata, TableParams, TableUpdates};
pub use user_type::UserTypeMetadata;

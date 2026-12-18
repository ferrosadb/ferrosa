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

//! The names of the schema objects the group's APPLIED state holds.
//!
//! [`super::state_machine::FerrosStateMachine`] moves into openraft, so nothing
//! outside it can read [`RaftState`]. The state machine publishes this view
//! after every applied schema change and every adopted snapshot. The
//! post-election object replay compares the local registry against it and
//! proposes only what the group lacks (CL-107): re-proposing an index the group
//! already has would rebuild it from every SSTable on every member.
//!
//! Correct when a name is listed if and only if the applied state holds it.

use std::collections::BTreeSet;

use ferrosa_common::CqlType;

use super::state_machine::RaftState;

/// (keyspace, object name, argument types): the identity of an overload.
pub type CallableKey = (String, String, Vec<CqlType>);

/// Identities only, never definitions, so publishing one stays cheap.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ReplicatedSchema {
    pub keyspaces: BTreeSet<String>,
    /// (keyspace, table)
    pub tables: BTreeSet<(String, String)>,
    /// (keyspace, type)
    pub types: BTreeSet<(String, String)>,
    /// (keyspace, table, index)
    pub indexes: BTreeSet<(String, String, String)>,
    pub functions: BTreeSet<CallableKey>,
    pub aggregates: BTreeSet<CallableKey>,
}

impl From<&RaftState> for ReplicatedSchema {
    fn from(state: &RaftState) -> Self {
        Self {
            keyspaces: state.keyspaces.keys().cloned().collect(),
            tables: state.tables.keys().cloned().collect(),
            types: state.types.keys().cloned().collect(),
            indexes: state.indexes.keys().cloned().collect(),
            functions: state.functions.keys().cloned().collect(),
            aggregates: state.aggregates.keys().cloned().collect(),
        }
    }
}

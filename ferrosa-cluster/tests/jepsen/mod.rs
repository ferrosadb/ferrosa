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

//! Jepsen-style test infrastructure for Ferrosa.
//!
//! This module provides a deterministic linearizability checker and nemesis
//! framework built on top of the existing [`TestCluster`]. Unlike the real
//! Clojure Jepsen, this is a pure-Rust implementation focused on:
//!
//! - Programmatic cluster provisioning (3-node TestCluster)
//! - CQL-level client operations (read/write to a register)
//! - Nemesis controllers (partition, kill, slow, clock skew, pause)
//! - History recording with wall-clock timestamps
//! - Sequential consistency / linearizability checking

pub mod infrastructure;
pub mod register;

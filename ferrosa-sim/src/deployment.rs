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

//! Cluster formation lifecycle, shared with `ferrosa-cluster`.
//!
//! This file used to hold a SECOND copy of `DeploymentMode`, with the comment
//! "the two enums are kept in lock-step manually". They were not. The mirror
//! had four variants where the real one has six -- no `DegradedPair`, no
//! `DegradedCluster` -- so the simulator could not represent a degraded
//! cluster, and therefore could not simulate the failure that matters most:
//! a node that has held a quorum losing one.
//!
//! Both now use the definition in `ferrosa-common`, which depends on neither
//! openraft nor sled, so the reason `ferrosa-sim` avoids `ferrosa-cluster`
//! (ADR-017) still holds.

pub use ferrosa_common::deployment_mode::DeploymentMode;

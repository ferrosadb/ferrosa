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

//! Bootstrap phase-runner skeleton.
//!
//! The live `transition_to_cluster` path still executes most phase bodies inline,
//! but it now consumes this named runner seam for the canonical ordering. Follow-up
//! cards can move one phase body at a time behind this API while preserving logs,
//! metrics labels, and tests.

use super::BootstrapPhase;

#[derive(Debug, Clone, Copy, Default)]
pub struct BootstrapPhaseRunner;

impl BootstrapPhaseRunner {
    pub fn canonical() -> Self {
        Self
    }

    pub fn phase_order(self) -> &'static [BootstrapPhase] {
        BootstrapPhase::all()
    }
}

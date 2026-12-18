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

//! Per-query bump arena for UDF type conversion allocations.
//!
//! Reduces allocation pressure during UDF evaluation by bulk-freeing
//! all intermediate WitCqlValue allocations when the query completes.

use bumpalo::Bump;

/// Per-query arena. Created at query start, dropped at query end.
/// Optimizes the CqlValue -> WitCqlValue intermediate allocations.
///
/// Note: The WitCqlValue -> Val conversion produces owned Val::String
/// and Val::List values required by Wasmtime's API — these cannot use
/// the arena. The benefit is in argument preparation (once per arg per row).
pub struct UdfArena {
    bump: Bump,
}

impl UdfArena {
    /// Create a new arena with default capacity.
    pub fn new() -> Self {
        Self { bump: Bump::new() }
    }

    /// Create a new arena pre-allocated for an estimated number of rows.
    pub fn with_capacity(estimated_rows: usize, args_per_row: usize) -> Self {
        // ~64 bytes per WitCqlValue on average
        let capacity = estimated_rows * args_per_row * 64;
        Self {
            bump: Bump::with_capacity(capacity),
        }
    }

    /// Get a reference to the underlying bump allocator.
    pub fn bump(&self) -> &Bump {
        &self.bump
    }

    /// Reset the arena, freeing all allocations.
    pub fn reset(&mut self) {
        self.bump.reset();
    }
}

impl Default for UdfArena {
    fn default() -> Self {
        Self::new()
    }
}

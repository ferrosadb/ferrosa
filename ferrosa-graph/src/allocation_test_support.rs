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

//! Thread-local allocation traffic guards for synchronous executor tests.
//!
//! The `GlobalAlloc` implementation is unavoidably `unsafe`, and this crate is sealed with
//! `#![forbid(unsafe_code)]`, so the impl lives in the dev-only `ferrosa-alloc-count` crate and this
//! module does only the safe half: installing it as the test binary's global allocator.

#[global_allocator]
static ALLOCATOR: ferrosa_alloc_count::CountingAllocator = ferrosa_alloc_count::CountingAllocator;

pub(crate) fn allocated_bytes<T>(operation: impl FnOnce() -> T) -> (T, usize) {
    ferrosa_alloc_count::allocated_bytes(operation)
}

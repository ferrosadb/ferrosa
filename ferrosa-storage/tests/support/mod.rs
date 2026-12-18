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

//! Shared test support for `ferrosa-storage` integration tests.
//!
//! Each `tests/*.rs` compiles as its own integration-test crate, so every test
//! binary that needs this support code pulls it in independently via
//! `mod support;` (see `tests/sidecar_golden.rs` and
//! `tests/sidecar_golden_regen.rs`).
//!
//! Keep it free of `#[test]`s: those would be collected and run by every
//! consumer.

// Each integration-test binary compiles its own copy of this module tree and
// only uses part of its API, so plain `dead_code` warnings fire per-binary for
// whatever the OTHER binary uses. `-D warnings` in the crate's clippy gate
// would otherwise fail a binary for not calling every helper meant for its
// sibling. Mirrors `ferrosa-sstable/tests/support/mod.rs`.
#[allow(dead_code)]
pub mod sidecar_golden;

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

//! Library interface for `ferrosa-ctl` command implementations.
//!
//! Re-exports the `commands` module so integration tests can call
//! the command functions directly against a live test server.

#![forbid(unsafe_code)]

pub mod auth;
pub mod commands;
pub mod credentials;
pub mod tui;

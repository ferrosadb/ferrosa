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

//! WASM-sandboxed User-Defined Function execution for Ferrosa.
//!
//! This crate provides the [`UdfExecutor`] which compiles, caches, and
//! invokes WASM Component Model modules for CQL UDFs.  All Wasmtime
//! internals are encapsulated here — the CQL layer sees only the
//! `call()` method.

// UDF calls cross a Wasm sandbox boundary that dwarfs a register return; UdfError (48 B) conversion is tracked on t_89e82938.
#![allow(clippy::result_large_err)]

pub mod arena;
/// Inline AssemblyScript -> WASM compilation (feature `asc-udf`).
#[cfg(feature = "asc-udf")]
pub mod asc;
/// Componentize an asc core module to the `udf` WIT ABI (feature `asc-udf`).
#[cfg(feature = "asc-udf")]
pub mod component;
pub mod convert;
pub mod error;
pub mod executor;
/// Compiled PL/pgSQL functions: the `routine` world runner (D13).
pub mod plpgsql;
pub mod sandbox;

pub use arena::UdfArena;
pub use error::UdfError;
pub use executor::{FunctionKind, StreamingAggregateInvocation, UdfExecutor};
pub use plpgsql::{BoxedHost, PlpgsqlComponent};
pub use sandbox::SandboxConfig;

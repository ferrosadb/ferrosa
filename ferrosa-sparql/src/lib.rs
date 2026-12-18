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

//! SPARQL 1.1 Query and Update endpoint for Ferrosa.
//!
//! Parses SPARQL via the `spargebra` crate, translates algebra trees to
//! storage reads against ferrosa's CQL-backed triple store, and serializes
//! results with its own writers (JSON, XML, CSV/TSV, N-Triples).

#![forbid(unsafe_code)]

mod aggregate;
mod bind;
pub mod engine;
pub mod error;
pub mod executor;
pub mod filter;
pub mod http;
pub mod migration;
pub mod namespace;
pub mod nesting;
pub mod planner;
pub mod property_path;
pub mod rdf_star;
pub mod results;
mod spill;
pub mod triple_store;
pub mod update;

mod negotiation;

mod protocol;

mod response;

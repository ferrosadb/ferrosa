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

//! Module: `ferrosa-jsonb`, the jsonb value model (D5a: ferrosa owns the codec).
//! Correctness: correct when every limit is enforced incrementally with a typed
//! error, tunables never exceed a compiled ceiling, and reads use only ceilings.
//! Last revised: 2026-09-28
//! Last changed: T-100 scaffold: error types, `Limits`, `HardCeilings`.
//!
//! Leaf crate: depends on no other ferrosa crate and on no arrow-rs crate.
//! Only [`error`] and [`limits`] exist so far; the value, codec and validator
//! arrive in later packets (T-101 onward).

#![forbid(unsafe_code)]

pub mod access;
pub mod builder;
pub mod copy;
pub mod encode;
mod eq_hash;
pub mod error;
pub mod limits;
pub mod number;
pub mod order;
pub mod parse;
pub mod print;
pub mod reader;
mod serde_impl;
mod validate;
pub mod value;

pub use order::comparison_faults;
pub use value::JsonbValue;

pub use builder::{Encoded, JsonbBuilder};
pub use copy::copy_value;
pub use encode::{BIGDECIMAL_PRIMITIVE_ID, ENVELOPE};
pub use print::{print_to_string, print_value, PrintError, TextStyle};
pub use reader::{ArrayIter, ArrayRef, JsonbRef, ObjectIter, ObjectRef, ValueKind, ValueRef};

pub use error::{EncodingFault, JsonbError, LimitsError};
pub use limits::{
    DuplicateKeyPolicy, HardCeilings, Limits, LimitsConfig, HARD_MAX_DEPTH,
    HARD_MAX_DIGITS_AFTER_POINT, HARD_MAX_DIGITS_BEFORE_POINT, HARD_MAX_ENCODED_BYTES,
};
pub use number::{Number, NumberKind};
pub use parse::{
    parse_text, parse_text_observed, parse_text_observed_with, parse_text_with,
    DuplicateKeyObserver, InflightBudget, InflightPermit, NulPolicy,
};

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

//! CQL data type descriptors.
//!
//! [`DataType`] names the CQL scalar types that can appear in column
//! definitions. It is deliberately exhaustive (not `#[non_exhaustive]`) so the
//! compiler flags every downstream match when a type is added.
//!
//! The display representation uses the lowercase CQL keyword, e.g.
//! `DataType::BigInt` formats as `"bigint"`.

use std::fmt;

/// A CQL scalar type descriptor.
///
/// Used in column definitions to describe what kind of data a column holds.
/// The raw bytes for a value live in [`crate::CellValue`]; `DataType` adds
/// the type layer on top.
///
/// This enum is deliberately **not** `#[non_exhaustive]`: downstream matches
/// must be exhaustive so the compiler flags every site when a variant is
/// added (jsonb hazard H3, decision M3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DataType {
    /// UTF-8 string (`text` / `varchar`).
    Text,
    /// 32-bit signed integer.
    Int,
    /// 64-bit signed integer.
    BigInt,
    /// 64-bit IEEE 754 floating-point.
    Double,
    /// Boolean.
    Boolean,
    /// Version 4 UUID.
    Uuid,
    /// IP address (`inet`).
    Inet,
    /// Timestamp (milliseconds since epoch in CQL; stored as `bigint`).
    Timestamp,
    /// Arbitrary bytes.
    Blob,
    /// Duration: months (i32), days (i32), nanoseconds (i64).
    Duration,
}

impl DataType {
    /// Returns `true` for numeric types: [`Int`](DataType::Int),
    /// [`BigInt`](DataType::BigInt), and [`Double`](DataType::Double).
    pub fn is_numeric(&self) -> bool {
        matches!(self, DataType::Int | DataType::BigInt | DataType::Double)
    }
}

impl fmt::Display for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            DataType::Text => "text",
            DataType::Int => "int",
            DataType::BigInt => "bigint",
            DataType::Double => "double",
            DataType::Boolean => "boolean",
            DataType::Uuid => "uuid",
            DataType::Inet => "inet",
            DataType::Timestamp => "timestamp",
            DataType::Blob => "blob",
            DataType::Duration => "duration",
        };
        f.write_str(name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_type_display() {
        assert_eq!(DataType::Text.to_string(), "text");
        assert_eq!(DataType::BigInt.to_string(), "bigint");
        assert_eq!(DataType::Uuid.to_string(), "uuid");
        assert_eq!(DataType::Timestamp.to_string(), "timestamp");
    }

    #[test]
    fn data_type_is_numeric() {
        assert!(DataType::Int.is_numeric());
        assert!(DataType::BigInt.is_numeric());
        assert!(DataType::Double.is_numeric());
        assert!(!DataType::Text.is_numeric());
        assert!(!DataType::Uuid.is_numeric());
    }
}

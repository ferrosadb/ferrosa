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

//! Owned projections move heap values; only repeated output columns fork data.
use ferrosa_sql::exec::{project, try_project};
use ferrosa_sql::types::{Row, Value};

fn text_pointer(row: &Row, column: usize) -> *const u8 {
    let Value::Text(value) = &row.0[column] else {
        panic!("text value")
    };
    value.as_ptr()
}

#[test]
fn fallible_projection_moves_reordered_payloads() {
    let input = Row(vec![
        Value::Text("first".repeat(1000).into()),
        Value::Text("second".repeat(1000).into()),
    ]);
    let pointers = [text_pointer(&input, 0), text_pointer(&input, 1)];
    let output = try_project(Box::new(std::iter::once(Ok(input))), vec![1, 0])
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(text_pointer(&output, 0), pointers[1]);
    assert_eq!(text_pointer(&output, 1), pointers[0]);
    assert_eq!(output.0[0], Value::Text("second".repeat(1000).into()));
}

#[test]
fn repeated_projection_shares_payload_and_preserves_both_values() {
    let input = Row(vec![Value::Text("payload".repeat(1000).into())]);
    let pointer = text_pointer(&input, 0);
    let output = project(Box::new(std::iter::once(input)), vec![0, 0])
        .next()
        .unwrap();
    assert_eq!(output.0[0], output.0[1]);
    assert_eq!(text_pointer(&output, 0), pointer);
    assert_eq!(text_pointer(&output, 1), pointer);
}

#[test]
#[should_panic]
fn identity_projection_rejects_a_short_input_row() {
    let input = Row(vec![Value::Int(1)]);
    let _ = try_project(Box::new(std::iter::once(Ok(input))), vec![0, 1])
        .next()
        .unwrap();
}

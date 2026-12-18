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

//! Copy one value out of a validated cell into a cell of its own: the result of
//! `jsonb -> key` and `jsonb -> index`.
//!
//! The walk keeps an explicit stack, so a deep value costs heap, not native stack;
//! its depth is already bounded by the source cell's limits.

use crate::builder::JsonbBuilder;
use crate::error::JsonbError;
use crate::limits::Limits;
use crate::reader::{ArrayIter, ObjectIter, ValueKind, ValueRef};
use crate::value::JsonbValue;

enum Walk<'a> {
    Obj(ObjectIter<'a>),
    Arr(ArrayIter<'a>),
}

/// `v` as a cell of its own, re-encoded canonically under `limits`.
pub fn copy_value(v: ValueRef<'_>, limits: Limits) -> Result<JsonbValue, JsonbError> {
    let mut b = JsonbBuilder::new(limits);
    let mut stack: Vec<Walk<'_>> = Vec::new();
    stack.extend(open(&mut b, v)?);
    while let Some(top) = stack.last_mut() {
        let next = match top {
            Walk::Obj(it) => match it.next() {
                Some(item) => {
                    let (key, v) = item?;
                    b.key(key)?;
                    Some(v)
                }
                None => None,
            },
            Walk::Arr(it) => it.next().transpose()?,
        };
        match next {
            Some(v) => stack.extend(open(&mut b, v)?),
            None => match stack.pop() {
                Some(Walk::Obj(_)) => b.end_object()?,
                Some(Walk::Arr(_)) => b.end_array()?,
                None => {}
            },
        }
    }
    JsonbValue::from_encoded(b.finish()?)
}

fn open<'a>(b: &mut JsonbBuilder, v: ValueRef<'a>) -> Result<Option<Walk<'a>>, JsonbError> {
    match v.kind()? {
        ValueKind::Object => {
            b.begin_object()?;
            Ok(Some(Walk::Obj(v.as_object()?.iter())))
        }
        ValueKind::Array => {
            b.begin_array()?;
            Ok(Some(Walk::Arr(v.as_array()?.iter())))
        }
        ValueKind::Null => b.null().map(|()| None),
        ValueKind::Bool => b.boolean(v.as_bool()?).map(|()| None),
        ValueKind::Number => b.number(v.as_number()?).map(|()| None),
        ValueKind::String => b.string(v.as_str()?).map(|()| None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::limits::LimitsConfig;
    use crate::parse::parse_text;
    use crate::HARD_MAX_ENCODED_BYTES;

    fn limits() -> Limits {
        Limits::from_config(&LimitsConfig::default(), HARD_MAX_ENCODED_BYTES as u64).unwrap()
    }

    fn cell(text: &str) -> JsonbValue {
        JsonbValue::from_encoded(parse_text(text.as_bytes(), &limits()).unwrap()).unwrap()
    }

    #[test]
    fn copying_the_root_reproduces_the_cell() {
        let doc = cell(r#"{"a":[1,{"b":null}],"c":"x","d":1.50}"#);
        let copy = copy_value(doc.view().unwrap().root(), limits()).unwrap();
        assert_eq!(copy.as_bytes(), doc.as_bytes());
    }

    #[test]
    fn copying_a_member_gives_that_member_as_its_own_cell() {
        let doc = cell(r#"{"a":{"b":[true,"s"]},"z":0}"#);
        let view = doc.view().unwrap();
        let member = view.root().as_object().unwrap().get("a").unwrap().unwrap();
        let copy = copy_value(member, limits()).unwrap();
        assert_eq!(copy.as_bytes(), cell(r#"{"b":[true,"s"]}"#).as_bytes());
        let scalar = view.root().as_object().unwrap().get("z").unwrap().unwrap();
        assert_eq!(
            copy_value(scalar, limits()).unwrap().as_bytes(),
            cell("0").as_bytes()
        );
    }
}
